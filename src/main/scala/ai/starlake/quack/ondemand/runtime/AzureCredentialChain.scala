package ai.starlake.quack.ondemand.runtime

import java.util.Locale

/** How an Azure data path signs on a node when the manager holds no `QOD_AZURE_CONNECTION_STRING`:
  * the instance's own identity (AKS workload identity, a VM's managed identity) through the azure
  * extension's `PROVIDER credential_chain`. The spawn scripts build that secret from the same two
  * settings (`NodeSecretFiles.CloudSettingKeys`) and apply the same rules; DuckDB itself accepts
  * any `CHAIN` text at CREATE and fails only at the first read, so the rules are checked here, at
  * boot. The manager creates no such secret: its DuckLake init reads and writes no data file.
  */
object AzureCredentialChain:

  val ChainEnv            = "QOD_AZURE_CREDENTIAL_CHAIN"
  val AccountEnv          = "QOD_AZURE_ACCOUNT_NAME"
  val ConnectionStringEnv = "QOD_AZURE_CONNECTION_STRING"

  /** Used when [[ChainEnv]] is unset or empty. `workload_identity` alone: with `managed_identity`
    * after it, a pod whose webhook or federated credential is missing would sign through IMDS with
    * the node pool's identity, one nobody chose. A VM names `managed_identity` itself.
    */
  val Default = "workload_identity"

  /** Whether the chain signs at all: opt-in, by setting either variable. With neither, an Azure
    * data path gets no `quack_azure` (as before this setting existed), so a deployment that signs
    * through its own initSql secret or the `azure_*` settings keeps doing so.
    */
  def enabled(chain: Option[String], account: Option[String]): Boolean =
    chain.exists(_.nonEmpty) || account.exists(_.nonEmpty)

  private val Token = "(cli|managed_identity|workload_identity|env|default)"
  // \z, not $: Java's $ also matches before a final line break.
  private val ChainRe = s"^$Token(;$Token)*\\z".r
  private val Account = "^[a-z0-9]{3,24}\\z".r

  /** The chain to use for a raw setting: [[Default]] when empty. Never trimmed: the spawn scripts
    * read the raw value nodes receive, so a padded one is refused here as it would be there.
    */
  def chainOf(raw: Option[String]): String = raw.filter(_.nonEmpty).getOrElse(Default)

  /** Why `raw` is no chain the azure extension reads, naming the variable, never the value. */
  def chainError(raw: Option[String]): Option[String] =
    Option.when(ChainRe.findFirstIn(chainOf(raw)).isEmpty)(
      s"$ChainEnv must be ';'-separated tokens of cli, managed_identity, workload_identity, env, " +
        "default"
    )

  /** Why `raw` is no storage account name, naming the variable, never the value. */
  def accountError(raw: Option[String]): Option[String] =
    raw
      .filter(_.nonEmpty)
      .filter(Account.findFirstIn(_).isEmpty)
      .map(_ => s"$AccountEnv must be 3 to 24 lowercase letters or digits")

  /** An az://, azure:// or abfss:// path (any case, as the spawn scripts match it). */
  def isAzurePath(path: String): Boolean =
    val lower = path.toLowerCase(Locale.ROOT)
    lower.startsWith("az://") || lower.startsWith("azure://") || lower.startsWith("abfss://")

  /** Whether an Azure `path` names no storage account, so a secret must: the azure extension reads
    * a URL as fully qualified only when its authority (between `://` and the first `/`) holds a
    * '.', as in `az://acct.blob.core.windows.net/c/` or `abfss://c@acct.dfs.core.windows.net/`.
    * `az://c/`, `azure://c/`, `abfss://c/` and `abfss://c@acct/` name none.
    */
  def namesNoAccount(path: String): Boolean =
    isAzurePath(path) && {
      val rest = path.substring(path.indexOf("://") + 3)
      !rest.takeWhile(_ != '/').contains('.')
    }

  /** Why a node of a database on `dataPath` could not run: the chain is on, no account is set and
    * the path names none. The azure extension then throws an internal error at the first data read
    * or write, which invalidates the node's whole DuckDB until it restarts. None when the path
    * names its account, when a connection string or the database's own keys (`ownStore`) sign it,
    * or when the chain is off.
    */
  def accountMissing(
      dataPath: String,
      ownStore: Boolean,
      readEnv: String => Option[String]
  ): Option[String] =
    val chain   = readEnv(ChainEnv)
    val account = readEnv(AccountEnv)
    Option.when(
      enabled(chain, account) && !account.exists(_.nonEmpty) && !ownStore &&
        !readEnv(ConnectionStringEnv).exists(_.nonEmpty) && namesNoAccount(dataPath)
    )(
      s"its data path $dataPath names no storage account, and $ChainEnv signs it with no " +
        s"$AccountEnv"
    )

  /** The ways out of [[accountMissing]]. */
  val AccountMissingFixes: List[String] = List(
    s"set $AccountEnv to the storage account and restart the manager",
    "point the database at a fully qualified path (az://<account>.blob.core.windows.net/<container>/" +
      " or abfss://<container>@<account>.dfs.core.windows.net/)"
  )
