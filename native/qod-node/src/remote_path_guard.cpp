#include "remote_path_guard.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"

#include <cctype>

namespace qod {

const char *const kRemotePathGuardName = "QodRemotePathGuard";

namespace {

const char *const kRemoteSchemes[] = {"az://", "azure://", "abfs://", "abfss://", "s3://",   "s3a://",
                                      "s3n://", "r2://",    "gs://",   "gcs://",   "http://", "https://",
                                      nullptr};

bool StartsWithIgnoringCase(const std::string &text, const char *prefix) {
	size_t i = 0;
	for (; prefix[i]; i++) {
		if (i >= text.size() ||
		    std::tolower(static_cast<unsigned char>(text[i])) != static_cast<unsigned char>(prefix[i])) {
			return false;
		}
	}
	return true;
}

//! `segment` with every "%2e" (any case) read as ".".
std::string DecodeDots(const std::string &segment) {
	std::string out;
	for (size_t i = 0; i < segment.size(); i++) {
		if (segment[i] == '%' && i + 2 < segment.size() && segment[i + 1] == '2' &&
		    (segment[i + 2] == 'e' || segment[i + 2] == 'E')) {
			out.push_back('.');
			i += 2;
		} else {
			out.push_back(segment[i]);
		}
	}
	return out;
}

//! Names no path: a catalog's file list is not the reader's to see.
std::string Refusal(const std::string &) {
	return "QoD: a remote path may not hold a '.' or '..' segment";
}

class RemotePathGuard : public duckdb::FileSystem {
	using optional_ptr_opener = duckdb::optional_ptr<duckdb::FileOpener>;

public:
	std::string GetName() const override {
		return kRemotePathGuardName;
	}
	bool CanHandleFile(const std::string &path) override {
		return HasRelativeRemoteSegment(path);
	}
	bool IsManuallySet() override {
		return true;
	}

	duckdb::unique_ptr<duckdb::FileHandle> OpenFile(const std::string &path, duckdb::FileOpenFlags,
	                                                optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool FileExists(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool DirectoryExists(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool IsPipe(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	void CreateDirectory(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool CreateDirectoryExtended(const std::string &path, const duckdb::CreateDirectoryOptions &,
	                             optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	void CreateDirectoriesRecursive(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	void RemoveDirectory(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool RemoveDirectoryExtended(const std::string &path, const duckdb::RemoveDirectoryOptions &,
	                             optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool ListFiles(const std::string &path, const std::function<void(const std::string &, bool)> &,
	               duckdb::FileOpener *) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	void MoveFile(const std::string &source, const std::string &, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(source));
	}
	void RemoveFile(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool TryRemoveFile(const std::string &path, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	void RemoveFiles(const duckdb::vector<std::string> &paths, optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(paths.empty() ? std::string() : paths[0]));
	}
	duckdb::vector<duckdb::OpenFileInfo> Glob(const std::string &path, duckdb::FileOpener *) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	duckdb::optional<duckdb::FileMetadata> GetStatsIfExists(const duckdb::OpenFileInfo &file,
	                                                        optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(file.path));
	}

protected:
	duckdb::unique_ptr<duckdb::FileHandle> OpenFileExtended(const duckdb::OpenFileInfo &path, duckdb::FileOpenFlags,
	                                                        optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path.path));
	}
	bool SupportsOpenFileExtended() const override {
		return true;
	}
	bool ListFilesExtended(const std::string &path, const std::function<void(duckdb::OpenFileInfo &)> &,
	                       optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool SupportsListFilesExtended() const override {
		return true;
	}
	duckdb::unique_ptr<duckdb::MultiFileList> GlobFilesExtended(const std::string &path, const duckdb::FileGlobInput &,
	                                                            optional_ptr_opener) override {
		throw duckdb::PermissionException(Refusal(path));
	}
	bool SupportsGlobExtended() const override {
		return true;
	}
};

} // namespace

bool HasRelativeRemoteSegment(const std::string &path) {
	const char *scheme = nullptr;
	for (auto s = kRemoteSchemes; *s; s++) {
		if (StartsWithIgnoringCase(path, *s)) {
			scheme = *s;
			break;
		}
	}
	if (!scheme) {
		return false;
	}
	auto rest = path.substr(std::string(scheme).size());
	auto slash = rest.find_first_of("/\\");
	if (slash == std::string::npos) {
		return false;
	}
	auto object = rest.substr(slash + 1);
	if (scheme[0] == 'h') {
		// http(s): the query and the fragment are no part of the path.
		auto end = object.find_first_of("?#");
		if (end != std::string::npos) {
			object = object.substr(0, end);
		}
	}
	size_t start = 0;
	while (start <= object.size()) {
		auto end = object.find_first_of("/\\", start);
		auto segment = DecodeDots(object.substr(start, end == std::string::npos ? std::string::npos : end - start));
		if (segment == "." || segment == "..") {
			return true;
		}
		if (end == std::string::npos) {
			break;
		}
		start = end + 1;
	}
	return false;
}

void RegisterRemotePathGuard(duckdb::DatabaseInstance &db) {
	db.GetFileSystem().RegisterSubSystem(duckdb::make_uniq<RemotePathGuard>());
}

} // namespace qod
