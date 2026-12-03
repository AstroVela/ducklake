#include "storage/ducklake_vortex_index_catalog.hpp"
#include "storage/ducklake_vortex_search.hpp"

#include "common/ducklake_util.hpp"
#include "common/ducklake_vortex_json.hpp"
#include "common/ducklake_vortex_gc_io.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/opener_file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/transaction/transaction_context.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_vortex_read_view.hpp"
#include "storage/ducklake_vortex_control.hpp"
#include "storage/ducklake_vortex_query_ffi.hpp"
#include "storage/ducklake_vortex_optimizer.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_vortex.hpp"
#include "mbedtls_wrapper.hpp"

#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
#include "storage/ducklake_vortex_dynamic.hpp"
#include "storage/ducklake_vortex_write.hpp"
#include "../vortex_dynamic/spfresh.hpp"
#include <cmath>
#endif

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <set>
#ifndef _WIN32
#include <cerrno>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace duckdb {
using namespace duckdb_yyjson;
using namespace vortex_detail;

namespace vortex_detail {
bool CheckDirectoryAccess(ClientContext &context, const string &root) {
	auto &fs = FileSystem::GetFileSystem(context);
	const bool exists = fs.DirectoryExists(root);
	auto &config = DBConfig::GetConfig(context);
	if (Settings::Get<EnableExternalAccessSetting>(config)) {
		return exists;
	}
	auto directory = config.SanitizeAllowedPath(root);
	if (!StringUtil::EndsWith(directory, "/")) {
		directory += "/";
	}
	// Native construction and collection access descendants through the qualified directory.
	auto allowed = std::any_of(config.options.allowed_directories.begin(), config.options.allowed_directories.end(),
	                           [&](const string &prefix) { return StringUtil::StartsWith(directory, prefix); });
	if (!allowed) {
		throw PermissionException("Vortex index cannot access directory \"%s\"", root);
	}
	return exists;
}

} // namespace vortex_detail

struct DuckLakeVortexCollectionLock::State {
	std::mutex lock;
	std::condition_variable changed;
	idx_t readers = 0;
	idx_t waiting_writers = 0;
	idx_t shared_waits = 0;
	bool writer = false;
};

DuckLakeVortexCollectionLock::DuckLakeVortexCollectionLock() : state(make_shared_ptr<State>()) {
}

DuckLakeVortexCollectionLock::Key::Key(shared_ptr<State> state_p, bool exclusive_p)
    : state(std::move(state_p)), exclusive(exclusive_p) {
}

DuckLakeVortexCollectionLock::Key::~Key() {
	std::lock_guard<std::mutex> guard(state->lock);
	if (exclusive) {
		state->writer = false;
	} else if (--state->readers) {
		return;
	}
	state->changed.notify_all();
}

unique_ptr<DuckLakeVortexCollectionLock::Key>
DuckLakeVortexCollectionLock::GetSharedLock(const std::function<void()> &check) {
	std::unique_lock<std::mutex> guard(state->lock);
	if (state->writer || state->waiting_writers) {
		state->shared_waits++;
		do {
			check();
			state->changed.wait_for(guard, std::chrono::milliseconds(1));
		} while (state->writer || state->waiting_writers);
	}
	check();
	auto key = make_uniq<Key>(state, false);
	state->readers++;
	return key;
}

unique_ptr<DuckLakeVortexCollectionLock::Key> DuckLakeVortexCollectionLock::TryGetSharedLock() {
	std::unique_lock<std::mutex> guard(state->lock, std::try_to_lock);
	if (!guard.owns_lock() || state->writer || state->waiting_writers) {
		return nullptr;
	}
	auto key = make_uniq<Key>(state, false);
	state->readers++;
	return key;
}

idx_t DuckLakeVortexCollectionLock::SharedWaitCount() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->shared_waits;
}

idx_t DuckLakeVortexCollectionLock::WaitingWriterCount() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->waiting_writers;
}

unique_ptr<DuckLakeVortexCollectionLock::Key>
DuckLakeVortexCollectionLock::GetExclusiveLock(const std::function<void()> &check) {
	std::unique_lock<std::mutex> guard(state->lock);
	state->waiting_writers++;
	try {
		while (state->writer || state->readers) {
			check();
			state->changed.wait_for(guard, std::chrono::milliseconds(1));
		}
		check();
		auto key = make_uniq<Key>(state, true);
		state->waiting_writers--;
		state->writer = true;
		return key;
	} catch (...) {
		state->waiting_writers--;
		state->changed.notify_all();
		throw;
	}
}

unique_ptr<DuckLakeVortexCollectionLock::Key> DuckLakeVortexCollectionLock::TryGetExclusiveLock() {
	std::unique_lock<std::mutex> guard(state->lock, std::try_to_lock);
	if (!guard.owns_lock() || state->writer || state->waiting_writers || state->readers) {
		return nullptr;
	}
	auto key = make_uniq<Key>(state, true);
	state->writer = true;
	return key;
}

namespace {
const char *CATALOG_TABLE = "ducklake_vortex_indexes_v1";
const char *GENERATIONS = "ducklake_vortex_generations_v1";
const char *GENERATION_REFS = "ducklake_vortex_generation_refs_v1";
const char *BUILDS = "ducklake_vortex_builds_v1";
const char *REWRITES = "ducklake_vortex_rewrites_v1";
const char *DYNAMIC_HEADS = "ducklake_vortex_dynamic_heads_v1";
const char *DYNAMIC_BACKEND = "spfresh.dynamic";
const idx_t MAX_MANIFEST = 1024 * 1024;
const idx_t MAX_ARTIFACTS = 64 * 1024 * 1024;
const idx_t MAX_BUILD_CLEANUP_ENTRIES = 4096;

string Hash(const string &bytes) {
	return "sha256:" + Hex(duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(bytes));
}

struct Parsed {
	explicit Parsed(const string &bytes) : doc(yyjson_read(bytes.data(), bytes.size(), 0), yyjson_doc_free) {
		if (!doc) {
			throw InvalidInputException("Invalid Vortex index JSON");
		}
	}
	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc.get());
	}
	std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> doc;
};

yyjson_val *Member(yyjson_val *object, const char *name) {
	auto value = yyjson_obj_get(object, name);
	if (!value) {
		throw InvalidInputException("Missing Vortex index member: %s", name);
	}
	return value;
}

void Object(yyjson_val *value, idx_t count) {
	if (!yyjson_is_obj(value) || yyjson_obj_size(value) != count) {
		throw InvalidInputException("Vortex index object shape mismatch");
	}
}

string Text(yyjson_val *value) {
	if (!yyjson_is_str(value)) {
		throw InvalidInputException("Vortex index requires a string");
	}
	return string(yyjson_get_str(value), yyjson_get_len(value));
}
string Text(yyjson_val *object, const char *name) {
	return Text(Member(object, name));
}
idx_t Number(yyjson_val *value) {
	if (!yyjson_is_uint(value)) {
		throw InvalidInputException("Vortex index requires an unsigned integer");
	}
	return yyjson_get_uint(value);
}
idx_t Number(yyjson_val *object, const char *name) {
	return Number(Member(object, name));
}
void Array(yyjson_val *value) {
	if (!yyjson_is_arr(value)) {
		throw InvalidInputException("Vortex index requires an array");
	}
}

void Name(const string &name) {
	if (name.empty() || name.size() > 128 || name.find('\0') != string::npos) {
		throw InvalidInputException("Invalid Vortex index name");
	}
}

string ResolveLocalPath(const string &path, const char *missing_message = nullptr) {
#ifdef _WIN32
	throw NotImplementedException("Native Vortex index publication is qualified on POSIX paths");
#else
	std::unique_ptr<char, decltype(&free)> resolved(realpath(path.c_str(), nullptr), free);
	if (!resolved) {
		if (errno == ENOENT && missing_message) {
			throw InvalidInputException("%s", missing_message);
		}
		throw InvalidInputException("Cannot resolve local Vortex index path: %s", path);
	}
	return resolved.get();
#endif
}

string Canonical(const string &path) {
	if (path != ResolveLocalPath(path)) {
		throw InvalidInputException("Vortex index paths must be canonical and contain no symlinks: %s", path);
	}
	return path;
}

void CheckInterrupted(Connection &owner, ClientContext &caller) {
	if (caller.IsInterrupted() || owner.context->IsInterrupted()) {
		throw InterruptException();
	}
}

void CheckInterrupted(ClientContext &context) {
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
}

void CheckBuildDirectoryAccess(ClientContext &context, const string &root) {
	if (!CheckDirectoryAccess(context, root)) {
		throw IOException("Vortex index output directory does not exist: %s", root);
	}
}

void CheckBuildReferenceWriteAccess(FileSystem &fs, const string &path) {
	auto &opener = fs.Cast<OpenerFileSystem>();
	if (opener.IsDuckDBExtensionName(path)) {
		opener.VerifyCanAccessExtension(path, FileFlags::FILE_FLAGS_WRITE);
	}
}

void OutsideManagedDataPath(const string &path, const string &data_path) {
	auto prefix = data_path == "/" ? data_path : data_path + "/";
	if (path == data_path || StringUtil::StartsWith(path, prefix)) {
		throw InvalidInputException("Vortex index artifacts must be outside the managed data path");
	}
}

void CheckCollectibleDirectory(const string &directory, const string &data_path) {
	OutsideManagedDataPath(directory, data_path);
	OutsideManagedDataPath(data_path, directory);
}

string Read(FileSystem &fs, const string &path, idx_t limit, bool canonical) {
	if (canonical && !fs.IsPathAbsolute(path)) {
		throw InvalidInputException("Vortex index paths must be absolute");
	}
	if (canonical) {
		Canonical(path);
	}
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	auto size = handle->GetFileSize();
	if (handle->GetType() != FileType::FILE_TYPE_REGULAR || size < 0 || idx_t(size) > limit) {
		throw InvalidInputException("Vortex index file exceeds its byte budget or is not regular");
	}
	string bytes(idx_t(size), '\0');
	if (size) {
		handle->Read(&bytes[0], size, 0);
	}
	return bytes;
}

string Verify(FileSystem &fs, const string &path, yyjson_val *artifact, idx_t limit, const string &data_path) {
	Object(artifact, 3);
	OutsideManagedDataPath(path, data_path);
	auto bytes = Read(fs, path, limit, true);
	if (bytes.size() != Number(artifact, "size") || Hash(bytes) != Text(artifact, "checksum")) {
		throw InvalidInputException("Sealed Vortex artifact size/checksum mismatch");
	}
	return bytes;
}

DuckLakeVortexIndex ParseReference(const string &bytes, const string &uuid, idx_t field_id) {
	Parsed parsed(bytes);
	auto value = parsed.Root();
	Object(value, 7);
	if (Number(value, "format_version") != 1 || Text(value, "table_uuid") != uuid ||
	    Number(value, "field_id") != field_id || Text(value, "metric") != "squared_l2") {
		throw InvalidInputException("Vortex index table, field or metric mismatch");
	}
	auto dim = Number(value, "dimension");
	if (dim == 0 || dim > 4096 || field_id > NumericLimits<uint32_t>::Maximum()) {
		throw InvalidInputException("Invalid Vortex index dimension or field ID");
	}
	DuckLakeVortexIndex result;
	result.field_id = uint32_t(field_id);
	result.dimension = uint32_t(dim);
	result.reference = bytes;
	result.revision = 0;
	auto snapshot = Member(value, "snapshot");
	Object(snapshot, 4);
	auto files = Member(snapshot, "files");
	Array(files);
	ViewJSON canonical;
	auto inventory = canonical.Array();
	idx_t previous = 0;
	for (idx_t i = 0; i < yyjson_arr_size(files); i++) {
		auto file = yyjson_arr_get(files, i);
		Object(file, 4);
		DuckLakeVortexIndexFile entry {Number(file, "id"), Text(file, "uri"), Text(file, "version"),
		                               Number(file, "row_count")};
		if ((i && entry.id <= previous) || entry.uri.empty()) {
			throw InvalidInputException("Invalid Vortex index file ordering");
		}
		previous = entry.id;
		auto item = canonical.Object();
		canonical.Number(item, "id", entry.id);
		canonical.Text(item, "uri", entry.uri);
		canonical.Text(item, "version", entry.version);
		canonical.Number(item, "row_count", entry.row_count);
		yyjson_mut_arr_append(inventory, item);
		result.files.push_back(std::move(entry));
	}
	if (result.files.empty() || Text(snapshot, "dataset_id") != "ducklake-physical-files:" + uuid ||
	    Text(snapshot, "schema_fingerprint") !=
	        "ducklake-file-vector-v1:" + to_string(field_id) + ":float32:" + to_string(dim) + ":squared_l2" ||
	    Text(snapshot, "version") != Hash(canonical.Finish(inventory))) {
		throw InvalidInputException("Vortex index physical snapshot mismatch");
	}
	auto generation = Member(value, "generation");
	Object(generation, 2);
	result.generation = Text(generation, "generation");
	CheckRelative(result.generation, true);
	auto manifest = Member(generation, "manifest");
	Object(manifest, 3);
	if (Text(manifest, "path") != "manifest.json") {
		throw InvalidInputException("Invalid Vortex manifest path");
	}
	return result;
}

string JSON(yyjson_val *value) {
	ViewJSON copy;
	return copy.Finish(yyjson_val_mut_copy(copy.doc.get(), value));
}

void CheckGenerationReference(const string &reference, const string &generation) {
	CheckRelative(generation, true);
	Parsed parsed(reference);
	auto value = parsed.Root();
	if (yyjson_obj_get(value, "backend")) {
		Object(value, 3);
		if (Text(value, "backend") != DYNAMIC_BACKEND || Number(value, "format_version") != 1) {
			throw InvalidInputException("Unsupported Vortex generation backend");
		}
		auto descriptor = Member(value, "generation");
		Object(descriptor, 2);
		auto manifest = Member(descriptor, "manifest");
		Object(manifest, 3);
		if (Text(descriptor, "generation") == generation && Text(manifest, "path") == "manifest.json") {
			return;
		}
	} else {
		auto index = ParseReference(reference, Text(value, "table_uuid"), Number(value, "field_id"));
		if (index.generation == generation) {
			return;
		}
	}
	throw InvalidInputException("Registered Vortex generation identity changed");
}

void Compose(DuckLakeVortexIndex &index, vector<DuckLakeVortexIndexSegment> segments, const string &uuid,
             const string &publication = "") {
	if (segments.size() > DuckLakeVortexIndex::MAX_SEGMENTS) {
		throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex segment count budget exceeded");
	}
	std::set<idx_t> files;
	std::set<string> generations;
	std::set<string> paths;
	idx_t remaining_rows = MinValue<idx_t>(100000, MAX_ARTIFACTS / sizeof(float) / index.dimension);
	index.files.clear();
	ViewJSON json;
	auto value = json.Object();
	if (!segments.empty()) {
		index.root = segments.back().root;
	}
	index.generation = segments.empty() ? "" : segments.back().generation;
	json.Number(value, "format_version", 3);
	json.Text(value, "table_uuid", uuid);
	json.Number(value, "field_id", index.field_id);
	json.Number(value, "dimension", index.dimension);
	json.Text(value, "root", index.root);
	json.Text(value, "publication", publication.empty() ? UUID::ToString(UUID::GenerateRandomUUID()) : publication);
	auto entries = json.Array();
	json.Add(value, "segments", entries);
	for (auto &segment : segments) {
		if (!generations.insert(segment.generation).second) {
			throw InvalidInputException("Duplicate Vortex segment generation");
		}
		for (auto &file : segment.files) {
			if (!files.insert(file.id).second) {
				throw InvalidInputException("Vortex segment file coverage overlaps");
			}
			if (!paths.insert(file.uri).second) {
				throw InvalidInputException("Vortex segment source paths overlap");
			}
			if (file.row_count > remaining_rows) {
				throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex segment row/vector budget exceeded");
			}
			remaining_rows -= file.row_count;
			index.files.push_back(file);
		}
		auto entry = json.Object();
		json.Text(entry, "root", segment.root);
		Parsed parsed(segment.reference);
		json.Add(entry, "reference", yyjson_val_mut_copy(json.doc.get(), parsed.Root()));
		yyjson_mut_arr_append(entries, entry);
	}
	std::sort(index.files.begin(), index.files.end(),
	          [](const DuckLakeVortexIndexFile &a, const DuckLakeVortexIndexFile &b) { return a.id < b.id; });
	index.reference = json.Finish(value);
	if (index.reference.size() > MAX_MANIFEST) {
		throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex segment manifest byte budget exceeded");
	}
	index.segments = std::move(segments);
}

DuckLakeVortexIndex ParseCatalogReference(const string &bytes, const string &uuid, optional_idx expected_field_id) {
	Parsed parsed(bytes);
	auto value = parsed.Root();
	Object(value, 7);
	auto field_id = Number(value, "field_id");
	if (Number(value, "format_version") != 3 || Text(value, "table_uuid") != uuid ||
	    field_id > NumericLimits<uint32_t>::Maximum() ||
	    (expected_field_id.IsValid() && field_id != expected_field_id.GetIndex()) || !Number(value, "dimension") ||
	    Number(value, "dimension") > 4096) {
		throw InvalidInputException("Unsupported Vortex segment manifest version or vector definition");
	}
	auto publication = Text(value, "publication");
	if (UUID::ToString(UUID::FromString(publication)) != publication) {
		throw InvalidInputException("Invalid Vortex plan publication identity");
	}
	auto entries = Member(value, "segments");
	Array(entries);
	if (yyjson_arr_size(entries) > DuckLakeVortexIndex::MAX_SEGMENTS) {
		throw InvalidInputException("Invalid Vortex segment count");
	}
	DuckLakeVortexIndex result;
	result.field_id = uint32_t(field_id);
	result.dimension = uint32_t(Number(value, "dimension"));
	result.root = Text(value, "root");
	if (result.root.empty() || result.root[0] != '/' || result.root.find('\0') != string::npos) {
		throw InvalidInputException("Invalid Vortex plan root");
	}
	vector<DuckLakeVortexIndexSegment> segments;
	for (idx_t i = 0; i < yyjson_arr_size(entries); i++) {
		auto entry = yyjson_arr_get(entries, i);
		Object(entry, 2);
		auto segment = ParseReference(JSON(Member(entry, "reference")), uuid, field_id);
		if (segment.dimension != result.dimension || segment.field_id != result.field_id) {
			throw InvalidInputException("Vortex segment vector specification mismatch");
		}
		auto root = Text(entry, "root");
		if (root.empty() || root[0] != '/' || root.find('\0') != string::npos) {
			throw InvalidInputException("Invalid Vortex segment root");
		}
		segments.push_back({root, segment.generation, segment.reference, segment.files});
	}
	if (!segments.empty() && result.root != segments.back().root) {
		throw InvalidInputException("Vortex plan root mismatch");
	}
	Compose(result, std::move(segments), uuid, publication);
	return result;
}

string VerifyGeneration(FileSystem &fs, const DuckLakeVortexIndex &index, const string &data_path, idx_t &remaining) {
	Parsed reference(index.reference);
	auto descriptor = Member(reference.Root(), "generation");
	auto directory = fs.JoinPath(index.root, index.generation);
	Canonical(directory);
	OutsideManagedDataPath(directory, data_path);
	auto bytes =
	    Verify(fs, fs.JoinPath(directory, "manifest.json"), Member(descriptor, "manifest"), MAX_MANIFEST, data_path);
	Parsed parsed(bytes);
	auto metadata = parsed.Root();
	Object(metadata, 9);
	auto backend = Text(metadata, "backend");
	auto backend_version = Number(metadata, "backend_version");
	if (backend == "spfresh.static" && backend_version == 1) {
		throw InvalidInputException("SPFresh v1 requires a full rebuild with ducklake_build_vortex_index");
	}
	if (Number(metadata, "format_version") != 1 || backend_version != 3 || backend != "spfresh.static" ||
	    Text(metadata, "generation") != index.generation || Text(metadata, "name").empty()) {
		throw InvalidInputException("Vortex sealed backend/generation mismatch");
	}
	// Parse the sealed snapshot through the same exact physical binding contract.
	ViewJSON copy;
	auto synthetic = yyjson_val_mut_copy(copy.doc.get(), reference.Root());
	yyjson_mut_obj_remove_key(synthetic, "snapshot");
	copy.Add(synthetic, "snapshot", yyjson_val_mut_copy(copy.doc.get(), Member(metadata, "snapshot")));
	auto sealed = ParseReference(copy.Finish(synthetic), Text(reference.Root(), "table_uuid"), index.field_id);
	if (sealed.files.size() != index.files.size()) {
		throw InvalidInputException("Sealed Vortex coverage mismatch");
	}
	index.ValidateCoverage(sealed.files);
	auto fields = Member(metadata, "fields");
	auto covered = Member(metadata, "covered_files");
	Array(fields);
	Array(covered);
	if (yyjson_arr_size(fields) != 1 ||
	    Text(yyjson_arr_get(fields, 0)) != "__ducklake_vortex_v1_field_" + to_string(index.field_id) ||
	    yyjson_arr_size(covered) != index.files.size()) {
		throw InvalidInputException("Sealed Vortex field/coverage mismatch");
	}
	for (idx_t i = 0; i < index.files.size(); i++) {
		if (Number(yyjson_arr_get(covered, i)) != index.files[i].id) {
			throw InvalidInputException("Sealed Vortex file coverage mismatch");
		}
	}
	auto artifacts = Member(metadata, "artifacts");
	Array(artifacts);
	if (yyjson_arr_size(artifacts) == 0) {
		throw InvalidInputException("Sealed Vortex artifact inventory is empty");
	}
	std::set<string> paths;
	for (idx_t i = 0; i < yyjson_arr_size(artifacts); i++) {
		auto artifact = yyjson_arr_get(artifacts, i);
		auto path = Text(artifact, "path");
		CheckRelative(path, false);
		if (!paths.insert(path).second) {
			throw InvalidInputException("Duplicate sealed Vortex artifact");
		}
		auto data = Verify(fs, fs.JoinPath(directory, "artifacts", path), artifact, remaining, data_path);
		remaining -= data.size();
	}
	return bytes;
}

struct NativeBuildInput {
	vector<DuckLakeVortexQuerySource> sources;
	DuckLakeVortexControl control;
	DuckLakeVortexBuildInput input;

	NativeBuildInput(ClientContext &context, DuckLakeVortexReadView &view, const string &reference_path,
	                 const string &generation, const string &workspace,
	                 const std::function<void(const string &)> &check)
	    : control {context, check, nullptr, view.sources} {
		for (auto &source : view.sources) {
			sources.push_back(
			    {source.file_id, reinterpret_cast<const uint8_t *>(source.bytes.data()), source.bytes.size()});
		}
		input = {reinterpret_cast<const uint8_t *>(view.admission_json.data()),
		         view.admission_json.size(),
		         sources.data(),
		         sources.size(),
		         reinterpret_cast<const uint8_t *>(view.managed_data_path.data()),
		         view.managed_data_path.size(),
		         reinterpret_cast<const uint8_t *>(reference_path.data()),
		         reference_path.size(),
		         reinterpret_cast<const uint8_t *>(generation.data()),
		         generation.size(),
		         reinterpret_cast<const uint8_t *>(workspace.data()),
		         workspace.size(),
		         DuckLakeVortexControl::Check,
		         &control};
	}

	void Check(const char *error = nullptr) {
		if (control.error) {
			std::rethrow_exception(control.error);
		}
		if (control.context.IsInterrupted()) {
			throw InterruptException();
		}
		if (error) {
			throw InvalidInputException("%s", error);
		}
	}
};

void BuildNative(ClientContext &context, DuckLakeVortexReadView &view, const string &reference_path,
                 const string &generation, const string &workspace, const std::function<void(const string &)> &check) {
	NativeBuildInput build(context, view, reference_path, generation, workspace, check);
	std::unique_ptr<char, decltype(&ducklake_vortex_build_error_free)> error(ducklake_vortex_build(&build.input),
	                                                                         ducklake_vortex_build_error_free);
	build.Check(error.get());
}

DuckLakeTableEntry &CheckRewriteIndex(DuckLakeTransaction &transaction, const DuckLakeSnapshot &snapshot,
                                      const DuckLakeVortexRewriteState &plan, const char *stage) {
	auto entry = transaction.GetCatalog().GetEntryById(transaction, snapshot, TableIndex(plan.table_id));
	if (!entry) {
		throw TransactionException("Vortex rewrite table disappeared before %s", stage);
	}
	if (entry->type != CatalogType::TABLE_ENTRY) {
		throw TransactionException("Vortex rewrite table identity changed before %s", stage);
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();
	if (table.GetTableUUID() != plan.table_uuid || table.schema.name != plan.schema || table.name != plan.table) {
		throw TransactionException("Vortex rewrite table identity changed before %s", stage);
	}
	auto current = DuckLakeVortexIndex::Lookup(transaction, table, plan.before.name);
	auto aliases =
	    DuckLakeVortexIndex::Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) +
	                                                " WHERE table_uuid=" + Value(plan.table_uuid).ToSQLString());
	if (current.ToJSON() != plan.before.ToJSON() || aliases->Fetch()->GetValue(0, 0).GetValue<idx_t>() != 1) {
		throw TransactionException("Vortex rewrite capture or index changed before %s", stage);
	}
	return table;
}

struct RewriteInputState {
	string identity;
	idx_t visible_rows = 0, source_bytes = 0;
	vector<idx_t> empty_files;
};

RewriteInputState RewriteInputs(ClientContext &context, DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
                                const DuckLakeVortexRewriteState &plan) {
	const bool count_visible = plan.retire || plan.to_f || plan.prune;
	RewriteInputState state;
	string ids, identity;
	set<idx_t> selected;
	for (auto &file : plan.selected_files) {
		if (!ids.empty()) {
			ids += ",";
		}
		ids += to_string(file.id);
		selected.insert(file.id);
	}
	auto snapshot = transaction.GetSnapshot();
	map<idx_t, set<idx_t>> inline_positions;
	auto append = [&](const string &query, bool collect_positions = false) {
		auto result = transaction.Query(snapshot, query);
		if (result->HasError()) {
			result->ThrowError();
		}
		idx_t count = 0;
		identity += "#";
		while (auto chunk = result->Fetch()) {
			CheckInterrupted(context);
			for (idx_t row = 0; row < chunk->size(); row++) {
				if (++count > 100000) {
					throw InvalidInputException("Vortex rewrite input state exceeds row budget");
				}
				if (collect_positions) {
					inline_positions[chunk->GetValue(0, row).GetValue<idx_t>()].insert(
					    chunk->GetValue(1, row).GetValue<idx_t>());
				}
				for (idx_t col = 0; col < chunk->ColumnCount(); col++) {
					auto value = chunk->GetValue(col, row).ToSQLString();
					if (value.size() + identity.size() + 32 > MAX_ARTIFACTS) {
						throw InvalidInputException("Vortex rewrite input state exceeds byte budget");
					}
					identity += to_string(value.size()) + ":" + value;
				}
			}
		}
		return count;
	};
	auto active = " AND begin_snapshot<={SNAPSHOT_ID} AND (end_snapshot IS NULL OR end_snapshot>{SNAPSHOT_ID})";
	append("SELECT * FROM {METADATA_CATALOG}.ducklake_table WHERE table_id=" + to_string(plan.table_id) + active);
	append("SELECT * FROM {METADATA_CATALOG}.ducklake_column WHERE table_id=" + to_string(plan.table_id) + active +
	       " ORDER BY column_id");
	if (append("SELECT * FROM {METADATA_CATALOG}.ducklake_data_file WHERE table_id=" + to_string(plan.table_id) +
	           " AND data_file_id IN (" + ids + ")" + active + " ORDER BY data_file_id") !=
	    plan.selected_files.size()) {
		throw TransactionException("Vortex rewrite input files changed before commit");
	}
	append("SELECT * FROM {METADATA_CATALOG}.ducklake_delete_file WHERE data_file_id IN (" + ids + ")" + active +
	       " ORDER BY delete_file_id");
	auto inlined = transaction.GetMetadataManager().GetInlinedDeletionTableName(table.GetTableId(), snapshot);
	identity += "#inline";
	if (!inlined.empty()) {
		append("SELECT file_id,row_id,begin_snapshot FROM {METADATA_CATALOG}." + inlined + " WHERE file_id IN (" + ids +
		           ") AND begin_snapshot<={SNAPSHOT_ID} ORDER BY file_id,row_id,begin_snapshot",
		       count_visible);
	} else {
		// Match an existing inline delete relation with no rows for the selected files.
		identity += "#";
	}
	map<idx_t, DuckLakeFileListExtendedEntry> sources;
	for (auto &file : transaction.GetMetadataManager().GetExtendedFilesForTable(table, snapshot)) {
		if (selected.count(file.file_id.index) && !sources.emplace(file.file_id.index, std::move(file)).second) {
			throw TransactionException("Vortex rewrite source has multiple active descriptors");
		}
	}
	idx_t remaining = MAX_ARTIFACTS;
	auto &fs = FileSystem::GetFileSystem(context);
	for (auto &file : plan.selected_files) {
		CheckInterrupted(context);
		auto entry = sources.find(file.id);
		if (entry == sources.end() || entry->second.row_count != file.row_count ||
		    entry->second.file.path != file.uri || entry->second.file.data_format != DataFileFormat::VORTEX ||
		    !entry->second.file.encryption_key.empty()) {
			throw TransactionException("Vortex rewrite source file identity changed");
		}
		auto &source = entry->second;
		auto bytes = Read(fs, source.file.path, remaining, false);
		remaining -= bytes.size();
		if (bytes.size() != source.file.file_size_bytes || Hash(bytes) != file.version) {
			throw TransactionException("Vortex rewrite input content changed before commit");
		}
		state.source_bytes += bytes.size();
		if (!source.delete_file.path.empty()) {
			auto mask = Read(fs, source.delete_file.path, remaining, false);
			remaining -= mask.size();
			identity += ":delete:" + to_string(source.delete_file_id.index) + ":" + Hash(mask);
			if (count_visible) {
				auto external = DuckLakeDeleteFilter::ScanDeleteFile(context, source.delete_file, optional_idx(),
				                                                     optional_idx(), source.row_count);
				auto &positions = inline_positions[file.id];
				positions.insert(external.deleted_rows.begin(), external.deleted_rows.end());
			}
		}
		if (count_visible) {
			// The active descriptor binds the masks to a file ID in this metadata snapshot.
			auto &positions = inline_positions[file.id];
			if (!positions.empty() && *positions.rbegin() >= source.row_count) {
				throw InvalidInputException("Vortex delete position exceeds source rows");
			}
			auto visible = source.row_count - positions.size();
			if (plan.prune) {
				if (!visible) {
					state.empty_files.push_back(file.id);
				} else if (visible != source.row_count) {
					throw InvalidInputException("Vortex pruning requires fully visible retained files");
				}
			}
			state.visible_rows += visible;
		}
	}
	if (plan.retire && state.visible_rows) {
		throw InvalidInputException("Vortex segment still has visible rows; retirement requires an empty B");
	}
	if (plan.prune && (state.empty_files.empty() || state.visible_rows < DuckLakeVortexIndex::MIN_BUILD_ROWS)) {
		throw InvalidInputException("Vortex pruning requires empty member files and at least 65 retained rows");
	}
	state.identity = Hash(identity);
	return state;
}

string GenerationWhere(const string &root, const string &generation) {
	return " WHERE index_root COLLATE C=" + Value(root).ToSQLString() +
	       " AND generation COLLATE C=" + Value(generation).ToSQLString();
}

string LocalChild(const string &root, const string &child) {
	return root == "/" ? root + child : root + "/" + child;
}

string RewriteSourceName(const string &build_id) {
	return DuckLakeVortexIndex::RewriteSourcePrefix() + build_id + ".vortex";
}

// The publication lock serializes registration and publication with this check.
// Owners may share a root, but their workspace, generation and reference paths must be disjoint.
void CheckBuildOwnership(DuckLakeTransaction &transaction, const string &root, const string &generation,
                         const vector<string> &paths) {
	auto other = " WHERE NOT (index_root=" + Value(root).ToSQLString() +
	             " AND generation=" + Value(generation).ToSQLString() + ")";
	vector<string> values;
	for (auto &path : paths) {
		values.push_back("(" + Value(path).ToSQLString() + ")");
	}
	auto sql =
	    "WITH other_builds AS (SELECT * FROM {METADATA_CATALOG}." + string(BUILDS) + other +
	    "), owned(path) AS (SELECT workspace FROM other_builds UNION ALL SELECT reference_path FROM other_builds "
	    "WHERE reference_path<>'' "
	    "UNION ALL SELECT rtrim(index_root, '/') || '/' || generation FROM other_builds "
	    "UNION ALL SELECT rtrim(index_root, '/') || '/' || generation FROM {METADATA_CATALOG}." +
	    GENERATIONS + other + "), requested(path) AS (VALUES " + StringUtil::Join(values, ",") +
	    ") SELECT 1 FROM owned, requested WHERE starts_with(requested.path || '/', owned.path || '/') "
	    "OR starts_with(owned.path || '/', requested.path || '/') LIMIT 1";
	auto rows = DuckLakeVortexIndex::Query(transaction, sql)->Fetch();
	if (rows && rows->size()) {
		throw InvalidInputException("Vortex build path overlaps another registered owner");
	}
}

bool PublishedGeneration(DuckLakeTransaction &transaction, const string &root, const string &generation) {
	auto result = DuckLakeVortexIndex::Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." +
	                                                          string(GENERATIONS) + GenerationWhere(root, generation));
	if (result->Fetch()->GetValue(0, 0).GetValue<idx_t>()) {
		return true;
	}
	result = DuckLakeVortexIndex::Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." +
	                                                     string(GENERATION_REFS) + GenerationWhere(root, generation));
	return result->Fetch()->GetValue(0, 0).GetValue<idx_t>() != 0;
}

void ReconcileBuild(Connection &owner, const string &catalog, const string &id,
                    optional_ptr<const DuckLakeVortexCatalogIdentity> identity = nullptr) {
	try {
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, identity);
		auto result =
		    DuckLakeVortexIndex::Query(transaction, "SELECT index_root,generation,keep_generation,state FROM "
		                                            "{METADATA_CATALOG}." +
		                                                string(BUILDS) + " WHERE build_id=" + Value(id).ToSQLString());
		auto row = result->Fetch();
		if (!row || row->size() != 1) {
			throw InvalidInputException("Native Vortex build ownership disappeared");
		}
		bool keep_generation = row->GetValue(2, 0).GetValue<bool>() ||
		                       PublishedGeneration(transaction, StringValue::Get(row->GetValue(0, 0)),
		                                           StringValue::Get(row->GetValue(1, 0)));
		bool published = keep_generation || StringValue::Get(row->GetValue(3, 0)) == "published";
		DuckLakeVortexIndex::Query(transaction, "UPDATE {METADATA_CATALOG}." + string(BUILDS) + " SET state=" +
		                                            Value(published ? "published" : "abandoned").ToSQLString() +
		                                            ",keep_generation=" + string(keep_generation ? "true" : "false") +
		                                            " WHERE build_id=" + Value(id).ToSQLString());
		owner.Commit();
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		throw;
	}
}

void BuildState(Connection &owner, const string &catalog, const string &id, const string &state,
                optional_ptr<const DuckLakeVortexCatalogIdentity> identity = nullptr) {
	try {
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, identity);
		DuckLakeVortexIndex::Query(
		    transaction, "UPDATE {METADATA_CATALOG}." + string(BUILDS) + " SET state=" + Value(state).ToSQLString() +
		                     " WHERE build_id=" + Value(id).ToSQLString() +
		                     " AND keep_generation=false AND state IN ('allocated','building','sealed')");
		owner.Commit();
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		throw;
	}
}

void RegisterGeneration(DuckLakeTransaction &transaction, const DuckLakeVortexIndex &index, const string &manifest,
                        idx_t artifact_bytes) {
	auto where = GenerationWhere(index.root, index.generation);
	auto build = DuckLakeVortexIndex::Query(transaction, "SELECT state,keep_generation FROM {METADATA_CATALOG}." +
	                                                         string(BUILDS) + where);
	auto build_row = build->Fetch();
	if (build_row && build_row->size() && StringValue::Get(build_row->GetValue(0, 0)) == "deleting" &&
	    !build_row->GetValue(1, 0).GetValue<bool>()) {
		throw InvalidInputException("Native Vortex candidate collection has started");
	}
	auto result = DuckLakeVortexIndex::Query(
	    transaction, "SELECT manifest,artifact_bytes,state FROM {METADATA_CATALOG}." + string(GENERATIONS) + where);
	auto row = result->Fetch();
	if (row && row->size()) {
		if (StringValue::Get(row->GetValue(2, 0)) == "deleting") {
			throw InvalidInputException("Vortex generation collection has already started");
		}
		if (StringValue::Get(row->GetValue(0, 0)) != manifest ||
		    row->GetValue(1, 0).GetValue<idx_t>() != artifact_bytes) {
			throw InvalidInputException("Registered Vortex generation identity changed");
		}
		DuckLakeVortexIndex::Query(transaction,
		                           "UPDATE {METADATA_CATALOG}." + string(GENERATIONS) + " SET state='active'" + where);
	} else {
		DuckLakeVortexIndex::Query(transaction,
		                           "INSERT INTO {METADATA_CATALOG}." + string(GENERATIONS) + " VALUES(" +
		                               Value(index.root).ToSQLString() + "," + Value(index.generation).ToSQLString() +
		                               "," + Value(index.reference).ToSQLString() + "," +
		                               Value(manifest).ToSQLString() + "," + to_string(artifact_bytes) + ",'active')");
	}
	DuckLakeVortexIndex::Query(transaction, "UPDATE {METADATA_CATALOG}." + string(BUILDS) +
	                                            " SET state='published',keep_generation=true" + where);
}

void RetireUnreferencedGenerations(DuckLakeTransaction &transaction, const vector<std::pair<string, string>> &old) {
	for (auto &entry : old) {
		auto where = GenerationWhere(entry.first, entry.second);
		auto result = DuckLakeVortexIndex::Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." +
		                                                          string(GENERATION_REFS) + where);
		if (!result->Fetch()->GetValue(0, 0).GetValue<idx_t>()) {
			DuckLakeVortexIndex::Query(transaction, "UPDATE {METADATA_CATALOG}." + string(GENERATIONS) +
			                                            " SET state='retired'" + where);
		}
	}
}

void UpdateGenerationRefs(DuckLakeTransaction &transaction, const string &uuid, const DuckLakeVortexIndex &index) {
	auto owner =
	    " WHERE table_uuid=" + Value(uuid).ToSQLString() + " AND index_name=" + Value(index.name).ToSQLString();
	auto previous = DuckLakeVortexIndex::Query(transaction, "SELECT index_root,generation FROM {METADATA_CATALOG}." +
	                                                            string(GENERATION_REFS) + owner);
	vector<std::pair<string, string>> old;
	while (auto chunk = previous->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			old.emplace_back(StringValue::Get(chunk->GetValue(0, row)), StringValue::Get(chunk->GetValue(1, row)));
		}
	}
	DuckLakeVortexIndex::Query(transaction, "DELETE FROM {METADATA_CATALOG}." + string(GENERATION_REFS) + owner);
	for (auto &segment : index.segments) {
		DuckLakeVortexIndex::Query(
		    transaction, "INSERT INTO {METADATA_CATALOG}." + string(GENERATION_REFS) + " VALUES(" +
		                     Value(uuid).ToSQLString() + "," + Value(index.name).ToSQLString() + "," +
		                     Value(segment.root).ToSQLString() + "," + Value(segment.generation).ToSQLString() + ")");
	}
	RetireUnreferencedGenerations(transaction, old);
}

#ifndef _WIN32
struct CollectedFile {
	string path, checksum;
	idx_t size;
};

struct CollectionPlan {
	vector<CollectedFile> files;
	std::set<string> directories;
	std::set<string> paths;
};

CollectionPlan Plan(const string &reference, const string &manifest, idx_t artifact_bytes) {
	if (reference.size() > MAX_MANIFEST || manifest.size() > MAX_MANIFEST || artifact_bytes > MAX_ARTIFACTS) {
		throw InvalidInputException("Registered Vortex generation exceeds its byte budget");
	}
	Parsed parsed_reference(reference);
	auto descriptor = Member(Member(parsed_reference.Root(), "generation"), "manifest");
	if (Number(descriptor, "size") != manifest.size() || Text(descriptor, "checksum") != Hash(manifest)) {
		throw InvalidInputException("Registered Vortex manifest identity changed");
	}
	Parsed parsed(manifest);
	auto artifacts = Member(parsed.Root(), "artifacts");
	Array(artifacts);
	CollectionPlan plan;
	idx_t remaining = artifact_bytes;
	for (idx_t i = 0; i < yyjson_arr_size(artifacts); i++) {
		auto artifact = yyjson_arr_get(artifacts, i);
		Object(artifact, 3);
		auto path = Text(artifact, "path");
		CheckRelative(path, false);
		auto size = Number(artifact, "size");
		if (size > remaining || !plan.paths.insert("artifacts/" + path).second) {
			throw InvalidInputException("Invalid registered Vortex artifact inventory");
		}
		remaining -= size;
		plan.files.push_back({"artifacts/" + path, Text(artifact, "checksum"), size});
	}
	if (remaining || plan.files.empty()) {
		throw InvalidInputException("Registered Vortex artifact byte count mismatch");
	}
	plan.files.push_back({"manifest.json", Hash(manifest), manifest.size()});
	plan.paths.insert("manifest.json");
	for (auto &file : plan.files) {
		for (auto pos = file.path.find('/'); pos != string::npos; pos = file.path.find('/', pos + 1)) {
			plan.directories.insert(file.path.substr(0, pos));
		}
	}
	return plan;
}

void InspectDirectory(int32_t fd, const string &prefix, const CollectionPlan &plan) {
	auto copy = dup(fd);
	if (copy < 0) {
		throw IOException("Cannot inspect registered Vortex generation");
	}
	auto raw = fdopendir(copy);
	if (!raw) {
		close(copy);
		throw IOException("Cannot enumerate registered Vortex generation");
	}
	std::unique_ptr<DIR, decltype(&closedir)> directory(raw, closedir);
	while (true) {
		errno = 0;
		auto entry = readdir(directory.get());
		if (!entry) {
			if (errno) {
				throw IOException("Cannot enumerate registered Vortex generation");
			}
			break;
		}
		auto name = string(entry->d_name);
		if (name == "." || name == "..") {
			continue;
		}
		auto path = prefix.empty() ? name : prefix + "/" + name;
		struct stat info;
		if (fstatat(fd, name.c_str(), &info, AT_SYMLINK_NOFOLLOW)) {
			throw IOException("Cannot inspect registered Vortex path: %s", path);
		}
		if (plan.paths.count(path) && S_ISREG(info.st_mode)) {
			continue;
		}
		if (plan.directories.count(path) && S_ISDIR(info.st_mode)) {
			auto child = OpenDirectory(fd, name, false);
			InspectDirectory(child->fd, path, plan);
			continue;
		}
		throw InvalidInputException("Unexpected path in registered Vortex generation: %s", path);
	}
}

void VerifyCollectedFile(int32_t root, const CollectedFile &file, bool missing) {
	auto parent = OpenParent(root, file.path, missing);
	if (!parent.directory) {
		return;
	}
	auto raw = openat(parent.directory->fd, parent.name.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
	if (raw < 0) {
		if (missing && errno == ENOENT) {
			return;
		}
		throw IOException("Cannot open registered Vortex artifact: %s", file.path);
	}
	Descriptor descriptor(raw);
	struct stat info;
	if (fstat(raw, &info) || !S_ISREG(info.st_mode) || info.st_size < 0 || idx_t(info.st_size) != file.size) {
		throw InvalidInputException("Registered Vortex artifact size/type changed: %s", file.path);
	}
	string bytes(file.size, '\0');
	idx_t offset = 0;
	while (offset < bytes.size()) {
		auto count = pread(raw, &bytes[offset], bytes.size() - offset, offset);
		if (count < 0 && errno == EINTR) {
			continue;
		}
		if (count <= 0) {
			throw IOException("Cannot read registered Vortex artifact: %s", file.path);
		}
		offset += idx_t(count);
	}
	if (Hash(bytes) != file.checksum) {
		throw InvalidInputException("Registered Vortex artifact checksum changed: %s", file.path);
	}
}

void Unlink(int32_t root, const string &path, bool directory) {
	auto parent = OpenParent(root, path, true);
	if (!parent.directory) {
		return;
	}
	if (unlinkat(parent.directory->fd, parent.name.c_str(), directory ? AT_REMOVEDIR : 0) && errno != ENOENT) {
		throw IOException("Cannot remove registered Vortex path: %s", path);
	}
	SyncDirectory(parent.directory->fd);
}

void InspectBuild(int32_t fd, const string &prefix, CollectionPlan &plan,
                  const std::function<void(const string &)> &check) {
	auto copy = dup(fd);
	if (copy < 0) {
		throw IOException("Cannot retain owned Vortex build directory");
	}
	auto raw = fdopendir(copy);
	if (!raw) {
		close(copy);
		throw IOException("Cannot enumerate owned Vortex build directory");
	}
	std::unique_ptr<DIR, decltype(&closedir)> directory(raw, closedir);
	while (true) {
		errno = 0;
		auto entry = readdir(directory.get());
		if (!entry) {
			if (errno) {
				throw IOException("Cannot enumerate owned Vortex build directory");
			}
			break;
		}
		auto name = string(entry->d_name);
		if (name == "." || name == "..") {
			continue;
		}
		check("build_gc_inspecting");
		CheckRelative(name, true);
		auto path = prefix + "/" + name;
		if (plan.files.size() + plan.directories.size() >= MAX_BUILD_CLEANUP_ENTRIES) {
			throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex build cleanup entry budget exceeded");
		}
		struct stat info;
		if (fstatat(fd, name.c_str(), &info, AT_SYMLINK_NOFOLLOW)) {
			throw IOException("Cannot inspect owned Vortex build path");
		}
		if (S_ISDIR(info.st_mode)) {
			plan.directories.insert(path);
			auto child = OpenDirectory(fd, name, false);
			InspectBuild(child->fd, path, plan, check);
		} else if (S_ISREG(info.st_mode) && info.st_size >= 0) {
			plan.files.push_back({path, "", idx_t(info.st_size)});
		} else {
			throw InvalidInputException("Unexpected link/type in owned Vortex build path: %s", path);
		}
	}
}

bool RemoveBuildFile(int32_t root, const CollectedFile &file, idx_t &remaining, idx_t &reclaimed,
                     const std::function<void(const string &)> &check) {
	auto parent = OpenParent(root, file.path, true);
	if (!parent.directory) {
		return true;
	}
	struct stat info;
	if (fstatat(parent.directory->fd, parent.name.c_str(), &info, AT_SYMLINK_NOFOLLOW)) {
		if (errno == ENOENT) {
			return true;
		}
		throw IOException("Cannot inspect owned Vortex cleanup file");
	}
	if (!S_ISREG(info.st_mode) || info.st_size < 0) {
		throw InvalidInputException("Owned Vortex build file type changed");
	}
	auto bytes = info.st_nlink > 1 ? idx_t(0) : idx_t(info.st_size);
	if (bytes > remaining) {
		if (!remaining) {
			return false;
		}
		auto fd = openat(parent.directory->fd, parent.name.c_str(), O_WRONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
		if (fd < 0) {
			throw IOException("Cannot open owned Vortex scratch file for bounded cleanup");
		}
		Descriptor descriptor(fd);
		struct stat current;
		if (fstat(fd, &current) || current.st_dev != info.st_dev || current.st_ino != info.st_ino ||
		    current.st_nlink != 1 || current.st_size != info.st_size || ftruncate(fd, info.st_size - remaining) ||
		    fsync(fd)) {
			throw IOException("Cannot truncate owned Vortex scratch file safely");
		}
		SyncDirectory(parent.directory->fd);
		reclaimed += remaining;
		remaining = 0;
		check("build_gc_truncated");
		return false;
	}
	Unlink(root, file.path, false);
	remaining -= bytes;
	reclaimed += bytes;
	check("build_gc_file_deleted");
	return true;
}

void RemoveLinkedRewriteSource(ClientContext &context, int32_t root, const string &workspace_name,
                               const string &source_root, const string &source_name,
                               const std::function<void(const string &)> &check) {
	auto workspace = OpenDirectory(root, workspace_name, true);
	if (!workspace) {
		return;
	}
	struct stat private_file;
	if (fstatat(workspace->fd, "rewrite.vortex", &private_file, AT_SYMLINK_NOFOLLOW)) {
		if (errno == ENOENT) {
			return;
		}
		throw IOException("Cannot inspect private Vortex rewrite source");
	}
	if (!S_ISREG(private_file.st_mode) || private_file.st_nlink < 2) {
		return;
	}
	CheckDirectoryAccess(context, source_root);
	auto source = OpenRoot(source_root, true);
	if (!source) {
		return;
	}
	check("build_gc_before_unlink");
	CheckDirectoryAccess(context, source_root);
	struct stat destination;
	if (fstatat(source->fd, source_name.c_str(), &destination, AT_SYMLINK_NOFOLLOW)) {
		if (errno == ENOENT) {
			return;
		}
		throw IOException("Cannot inspect managed Vortex rewrite source");
	}
	if (S_ISREG(destination.st_mode) && destination.st_dev == private_file.st_dev &&
	    destination.st_ino == private_file.st_ino) {
		// Keep the private link until the managed link is gone. The ordinary
		// workspace cleanup accounts for bytes when it removes the last link.
		Unlink(source->fd, source_name, false);
		check("build_gc_file_deleted");
	}
}
#endif

} // namespace

DuckLakeVortexCatalogIdentity
DuckLakeVortexIndex::ResolveCatalog(ClientContext &context, const string &name, bool write, const char *operation,
                                    optional_ptr<const DuckLakeVortexCatalogIdentity> expected) {
	auto &transaction = context.transaction;
	const bool active_transaction = transaction.HasActiveTransaction();
	if (write &&
	    (!transaction.IsAutoCommit() || (active_transaction && transaction.ActiveTransaction().IsReadOnly()))) {
		throw TransactionException("%s controls require autocommit", operation);
	}
	auto &manager = DatabaseManager::Get(context);
	auto resolve = [&](const string &alias) {
		auto attached = manager.GetDatabase(alias);
		if (active_transaction && manager.GetDatabase(context, alias).get() != attached.get()) {
			throw TransactionException("%s caller attachment changed", operation);
		}
		return attached;
	};
	auto lake = resolve(name);
	if (!lake || lake->GetCatalog().GetCatalogType() != "ducklake") {
		throw InvalidInputException("%s requires an attached DuckLake catalog", operation);
	}
	auto &catalog = lake->GetCatalog().Cast<DuckLakeCatalog>();
	if (!catalog.MetadataType().empty() && catalog.MetadataType() != "duckdb") {
		throw InvalidInputException("%s requires native DuckDB metadata", operation);
	}
	const auto &metadata_name = catalog.MetadataDatabaseName();
	auto metadata = resolve(metadata_name);
	if (!metadata || manager.GetDatabase(name) != lake || manager.GetDatabase(metadata_name) != metadata) {
		throw TransactionException("%s catalog attachment changed", operation);
	}
	if (active_transaction) {
		auto caller_lake = transaction.ActiveTransaction().TryGetTransaction(*lake);
		if (caller_lake) {
			// A DuckLake transaction can retain its metadata attachment on a separate connection.
			auto &metadata_context = *caller_lake->Cast<DuckLakeTransaction>().GetConnection().context;
			if (manager.GetDatabase(metadata_context, metadata_name).get() != metadata.get()) {
				throw TransactionException("%s caller metadata attachment changed", operation);
			}
		}
	}
	if (write && (lake->IsReadOnly() || metadata->IsReadOnly())) {
		throw TransactionException("%s controls require a writable DuckLake attachment", operation);
	}
	if (expected && (lake->oid != expected->lake_oid || metadata->oid != expected->metadata_oid)) {
		throw TransactionException("%s catalog attachment changed", operation);
	}
	return {lake->oid, metadata->oid};
}

shared_ptr<DuckLakeVortexRewriteState> DuckLakeVortexRewriteState::Get(ClientContext &context) {
	return context.registered_state->Get<DuckLakeVortexRewriteState>("ducklake_vortex_rewrite");
}

string DuckLakeVortexIndex::StageRewriteInput(DuckLakeVortexRewriteState &plan, idx_t file_id, const string &uri,
                                              idx_t rows) {
	auto selected = std::find_if(plan.selected_files.begin(), plan.selected_files.end(),
	                             [&](const DuckLakeVortexIndexFile &file) { return file.id == file_id; });
	if (selected == plan.selected_files.end() || selected->uri != uri || selected->row_count != rows) {
		throw InvalidInputException("Vortex rewrite input descriptor changed");
	}
	// The collector also counts the workspace and the compactor's single output.
	if (plan.staged_inputs.size() >= MAX_BUILD_CLEANUP_ENTRIES - 2) {
		throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex rewrite input entry budget exceeded");
	}
	auto &caller = *plan.caller;
	CheckInterrupted(caller);
	auto &fs = FileSystem::GetFileSystem(caller);
	auto bytes = Read(fs, uri, MAX_ARTIFACTS - plan.staged_source_bytes, false);
	if (Hash(bytes) != selected->version) {
		throw InvalidInputException("Vortex rewrite input content version changed");
	}
	CheckInterrupted(caller);
	CheckBuildDirectoryAccess(caller, plan.workspace);
	auto path = LocalChild(plan.workspace, "input-" + to_string(file_id) + ".vortex");
	auto destination = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
	                                         FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
	if (!bytes.empty() && destination->Write(&bytes[0], bytes.size()) != static_cast<int64_t>(bytes.size())) {
		throw IOException("Cannot stage complete Vortex rewrite input");
	}
	plan.staged_source_bytes += bytes.size();
	plan.staged_inputs.push_back(path);
	return path;
}

void DuckLakeVortexIndex::CheckRewriteCommit(ClientContext &context, DuckLakeTransaction &transaction) {
	auto plan = DuckLakeVortexRewriteState::Get(context);
	if (!plan || (!plan->retire && !plan->prune && !plan->bind) ||
	    (plan->prune && plan->candidate.generation.empty())) {
		throw InvalidInputException("Vortex rewrite candidate is not prepared");
	}
	auto &caller = *plan->caller;
	CheckInterrupted(caller);
	const auto snapshot = transaction.RefreshVortexRewriteSnapshot();
	auto &table = CheckRewriteIndex(transaction, snapshot, *plan, "commit");
	auto inputs = RewriteInputs(caller, transaction, table, *plan);
	if (inputs.identity != plan->input_identity || (plan->prune && inputs.empty_files != plan->replaced)) {
		throw TransactionException("Vortex rewrite input or schema changed before commit");
	}
	plan->commit_snapshot_id = snapshot.snapshot_id + 1;
	if (plan->bind) {
		plan->new_file_id = snapshot.next_file_id;
		plan->bind(plan->new_file_id);
	}
	plan->check(plan->retire ? "retire_before_commit" : "rewrite_before_commit");
}

void DuckLakeVortexIndex::PublishRewrite(ClientContext &context, DuckLakeTransaction &transaction,
                                         const DuckLakeSnapshot &snapshot) {
	auto plan = DuckLakeVortexRewriteState::Get(context);
	if (!plan || snapshot.snapshot_id != plan->commit_snapshot_id) {
		throw TransactionException("Vortex rewrite commit snapshot mismatch");
	}
	auto entry = transaction.GetCatalog().GetEntryById(transaction, snapshot, TableIndex(plan->table_id));
	if (!entry) {
		throw TransactionException("Vortex rewrite table disappeared before publication");
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();
	auto current = Lookup(transaction, table, plan->before.name);
	if (current.ToJSON() != plan->before.ToJSON()) {
		throw TransactionException("Vortex rewrite publication revision conflict");
	}
	auto &caller = *plan->caller;
	auto &fs = FileSystem::GetFileSystem(caller);
	auto data_path = ResolveLocalPath(fs.ExpandPath(transaction.GetCatalog().DataPath()));
	auto files = transaction.GetMetadataManager().GetExtendedFilesForTable(table, snapshot);
	vector<DuckLakeVortexIndexFile> identities;
	idx_t remaining = MAX_ARTIFACTS;
	const bool writes_source = !plan->retire && !plan->prune;
	bool found_output = false;
	for (auto &file : files) {
		if (file.data_type != DuckLakeDataType::DATA_FILE) {
			continue;
		}
		if (std::find(plan->replaced.begin(), plan->replaced.end(), file.file_id.index) != plan->replaced.end()) {
			throw InvalidInputException("Vortex rewrite source stayed active");
		}
		CheckInterrupted(caller);
		auto bytes = Read(fs, file.file.path, remaining, false);
		remaining -= bytes.size();
		identities.push_back({file.file_id.index, file.file.path, Hash(bytes), file.row_count});
		if (writes_source && file.file.path == plan->new_path) {
			found_output = file.file_id.index == plan->new_file_id && file.row_count == plan->new_rows &&
			               bytes.size() == plan->new_bytes && file.file.file_size_bytes == plan->new_bytes &&
			               (!plan->to_f || identities.back().version == plan->output_version);
		}
	}
	if (writes_source && !found_output) {
		throw InvalidInputException("Vortex rewrite output file identity mismatch");
	}
	plan->candidate.ValidateCoverage(identities);
	remaining = MAX_ARTIFACTS;
	for (auto &segment : plan->candidate.segments) {
		auto part = ParseReference(segment.reference, plan->table_uuid, plan->before.field_id);
		part.root = segment.root;
		CheckInterrupted(caller);
		auto generation_path = LocalChild(part.root, part.generation);
		CheckCollectibleDirectory(generation_path, data_path);
		CheckBuildOwnership(transaction, part.root, part.generation, {generation_path});
		auto before = remaining;
		auto manifest = VerifyGeneration(fs, part, data_path, remaining);
		RegisterGeneration(transaction, part, manifest, before - remaining);
	}
	UpdateGenerationRefs(transaction, plan->table_uuid, plan->candidate);
	auto updated = Query(transaction, "UPDATE {METADATA_CATALOG}." + string(CATALOG_TABLE) +
	                                      " SET revision=" + to_string(plan->candidate.revision) +
	                                      ",index_root=" + Value(plan->candidate.root).ToSQLString() +
	                                      ",reference=" + Value(plan->candidate.reference).ToSQLString() +
	                                      " WHERE table_uuid=" + Value(plan->table_uuid).ToSQLString() +
	                                      " AND index_name=" + Value(plan->before.name).ToSQLString() +
	                                      " AND revision=" + to_string(plan->before.revision) + " RETURNING revision");
	if (!updated->Fetch()) {
		throw TransactionException("Vortex rewrite publication ownership changed");
	}
	if (plan->retire || plan->to_f || plan->prune) {
		vector<string> sources;
		set<DataFileIndex> source_ids;
		for (auto file_id : plan->replaced) {
			sources.push_back("(" + to_string(file_id) + ")");
			source_ids.insert(DataFileIndex(file_id));
		}
		// Keep the historical sources available to change feeds and mark their physical end.
		Query(transaction, "INSERT INTO {METADATA_CATALOG}." +
		                       string(DuckLakeMetadataManager::VortexRetiredSourceTable()) + " VALUES " +
		                       StringUtil::Join(sources, ","));
		auto masks = transaction.Query(snapshot, DuckLakeMetadataManager::DropDeleteFiles(source_ids));
		if (masks->HasError()) {
			masks->ThrowError();
		}
	}
	if (writes_source) {
		Query(transaction, "UPDATE {METADATA_CATALOG}." + string(REWRITES) + " SET keep_file=true,new_file_id=" +
		                       to_string(plan->new_file_id) + " WHERE build_id=" + Value(plan->build_id).ToSQLString());
	}
	if (plan->to_f) {
		Query(transaction, "INSERT INTO {METADATA_CATALOG}." +
		                       string(DuckLakeMetadataManager::VortexRewriteOutputTable()) + " VALUES (" +
		                       to_string(plan->new_file_id) + "," + to_string(snapshot.snapshot_id) + ")");
		Query(transaction, "UPDATE {METADATA_CATALOG}." + string(BUILDS) +
		                       " SET state='published' WHERE build_id=" + Value(plan->build_id).ToSQLString());
	}
	if (!plan->optimizer_run_id.empty()) {
		DuckLakeVortexOptimizer::RecordRewritePublication(transaction, *plan);
	}
	plan->check(plan->retire ? "retire_after_stage" : "rewrite_after_stage");
}

DuckLakeVortexCatalogIdentity DuckLakeVortexIndex::BoundCatalogIdentity(DuckLakeTransaction &transaction) {
	auto &catalog = transaction.GetCatalog();
	// Use the attachment pinned by this transaction's metadata connection.
	auto &metadata = Catalog::GetCatalog(*transaction.GetConnection().context, catalog.MetadataDatabaseName());
	return {catalog.GetAttached().oid, metadata.GetAttached().oid};
}

void DuckLakeVortexIndex::CheckCatalogIdentity(DuckLakeTransaction &transaction,
                                               const DuckLakeVortexCatalogIdentity &identity) {
	auto &catalog = transaction.GetCatalog();
	if (catalog.GetAttached().oid != identity.lake_oid) {
		throw TransactionException("Vortex catalog attachment changed");
	}
	if (BoundCatalogIdentity(transaction).metadata_oid != identity.metadata_oid) {
		throw TransactionException("Vortex metadata attachment changed");
	}
}

DuckLakeTransaction &DuckLakeVortexIndex::Begin(Connection &owner, const string &name,
                                                optional_ptr<const DuckLakeVortexCatalogIdentity> identity) {
	owner.BeginTransaction();
	auto &resolved = Catalog::GetCatalog(*owner.context, name);
	if (identity && resolved.GetAttached().oid != identity->lake_oid) {
		throw TransactionException("Vortex maintenance catalog attachment changed");
	}
	if (resolved.GetCatalogType() != "ducklake") {
		throw InvalidInputException("Vortex operations require an attached DuckLake catalog");
	}
	auto &catalog = resolved.Cast<DuckLakeCatalog>();
	if (!catalog.MetadataType().empty() && catalog.MetadataType() != "duckdb") {
		throw InvalidInputException("Vortex index catalog requires native DuckDB metadata");
	}
	auto &transaction = DuckLakeTransaction::Get(*owner.context, catalog);
	if (identity) {
		CheckCatalogIdentity(transaction, *identity);
	}
	transaction.GetSnapshot();
	return transaction;
}

void DuckLakeVortexIndex::Rollback(Connection &owner) {
	if (owner.context->transaction.HasActiveTransaction()) {
		owner.Rollback();
	}
}

void DuckLakeVortexIndex::Initialized(DuckLakeTransaction &transaction) {
	auto &catalog = transaction.GetCatalog();
	for (auto &name : {CATALOG_TABLE, GENERATIONS, GENERATION_REFS, BUILDS, REWRITES}) {
		if (!transaction.GetConnection().TableInfo(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(),
		                                           name)) {
			throw InvalidInputException("Vortex index catalog is not initialized");
		}
	}
}

unique_ptr<QueryResult> DuckLakeVortexIndex::Query(DuckLakeTransaction &transaction, const string &sql) {
	auto &catalog = transaction.GetCatalog();
	auto schema = DuckLakeUtil::SQLIdentifierToString(catalog.MetadataDatabaseName()) + "." +
	              DuckLakeUtil::SQLIdentifierToString(catalog.MetadataSchemaName());
	// Vortex statements qualify their tables with this token. Paths and descriptors in SQL literals are data.
	auto result = transaction.ExecuteRaw(DuckLakeUtil::ReplaceSkippingQuotes(sql, "{METADATA_CATALOG}", schema));
	if (result->HasError()) {
		result->ThrowError();
	}
	return result;
}

DuckLakeVortexCollectionLock &DuckLakeVortexIndex::PublicationLock() {
	static DuckLakeVortexCollectionLock lock;
	return lock;
}

DuckLakeVortexCollectionLock &DuckLakeVortexIndex::CollectionLock() {
	static DuckLakeVortexCollectionLock lock;
	return lock;
}

DuckLakeVortexIndex DuckLakeVortexIndex::Create(ClientContext &context, const string &catalog_name,
                                                const string &schema, const string &table_name, const string &name,
                                                const string &root, uint32_t dimension) {
	Name(name);
	if (!dimension || dimension > 4096 || root.empty() || root.size() > 65536 || root.find('\0') != string::npos) {
		throw InvalidInputException("Invalid Vortex index definition dimension or root");
	}
	auto identity = ResolveCatalog(context, catalog_name, true, "Vortex index creation");
	Connection owner(*context.db);
	auto interrupt = [&] {
		CheckInterrupted(owner, context);
	};
	auto publication = PublicationLock().GetExclusiveLock(interrupt);
	try {
		interrupt();
		auto &transaction = Begin(owner, catalog_name, &identity);
		Initialized(transaction);
		auto &catalog = transaction.GetCatalog();
		auto &table =
		    catalog.GetEntry<TableCatalogEntry>(*owner.context, schema, table_name).Cast<DuckLakeTableEntry>();
		DuckLakeVortex::ValidateTable(table);
		if (DuckLakeVortex::GetFormat(*owner.context, table) != DataFileFormat::VORTEX ||
		    table.GetColumns().PhysicalColumnCount() != 4 || table.GetColumns().LogicalColumnCount() != 4) {
			throw InvalidInputException("Vortex index definition requires a Vortex table with four business columns");
		}
		for (auto name : {"id", "category", "payload"}) {
			DuckLakeVortexReadView::ResolveField(table, name);
		}
		// QueryEnd releases schema pins. Own the field ID and UUID needed after the emptiness check.
		auto field_id = DuckLakeVortexReadView::ResolveField(table, "embedding").GetFieldIndex().index;
		auto uuid = table.GetTableUUID();
		auto existing = Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) +
		                                       " WHERE table_uuid=" + Value(uuid).ToSQLString() +
		                                       " AND index_name=" + Value(name).ToSQLString());
		if (existing->Fetch()->GetValue(0, 0).GetValue<idx_t>()) {
			throw InvalidInputException("Vortex named index already exists");
		}
		auto qualified = KeywordHelper::WriteOptionallyQuoted(catalog_name) + "." +
		                 KeywordHelper::WriteOptionallyQuoted(schema) + "." +
		                 KeywordHelper::WriteOptionallyQuoted(table_name);
		auto rows = owner.Query("SELECT 1 FROM " + qualified + " LIMIT 1");
		if (rows->HasError()) {
			rows->ThrowError();
		}
		if (rows->Fetch()) {
			throw InvalidInputException(
			    "Vortex index definition requires an empty table; build existing data explicitly");
		}
		auto &fs = FileSystem::GetFileSystem(context);
		if (!fs.IsPathAbsolute(root)) {
			throw InvalidInputException("Vortex index root must be absolute");
		}
		auto canonical_root = Canonical(root);
		CheckBuildDirectoryAccess(context, canonical_root);
		auto managed = fs.ExpandPath(catalog.DataPath());
		while (managed.size() > 1 && managed.back() == '/') {
			managed.pop_back();
		}
		if (!fs.IsPathAbsolute(managed)) {
			throw InvalidInputException("Vortex index managed data path must be absolute");
		}
		if (!fs.DirectoryExists(managed)) {
			fs.CreateDirectory(managed);
		}
		OutsideManagedDataPath(canonical_root, ResolveLocalPath(managed));
		DuckLakeVortexIndex result;
		result.name = name;
		result.revision = 1;
		result.field_id = field_id;
		result.dimension = dimension;
		result.root = canonical_root;
		DuckLakeVortexOptimizer::CheckIndexDefinition(transaction, uuid, result);
		Compose(result, {}, uuid);
		Query(transaction, "INSERT INTO {METADATA_CATALOG}." + string(CATALOG_TABLE) + " VALUES(" +
		                       Value(uuid).ToSQLString() + "," + Value(name).ToSQLString() + ",1," +
		                       Value(result.root).ToSQLString() + "," + Value(result.reference).ToSQLString() + ")");
		interrupt();
		owner.Commit();
		return result;
	} catch (...) {
		Rollback(owner);
		throw;
	}
}

void DuckLakeVortexIndex::Initialize(Connection &owner, const string &catalog, ClientContext &caller) {
	if (owner.context->transaction.HasActiveTransaction()) {
		throw InvalidInputException("Vortex index catalog requires an idle dedicated connection");
	}
	CheckInterrupted(owner, caller);
	auto guard = PublicationLock().GetExclusiveLock([&] { CheckInterrupted(owner, caller); });
	try {
		CheckInterrupted(owner, caller);
		auto &transaction = Begin(owner, catalog);
		Query(transaction,
		      "CREATE TABLE {METADATA_CATALOG}.ducklake_vortex_indexes_v1("
		      "table_uuid VARCHAR NOT NULL,index_name VARCHAR NOT NULL,revision BIGINT NOT NULL CHECK(revision>0),"
		      "index_root VARCHAR NOT NULL,reference VARCHAR NOT NULL,PRIMARY KEY(table_uuid,index_name))");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}.ducklake_vortex_generations_v1("
		                   "index_root VARCHAR NOT NULL,generation VARCHAR NOT NULL,reference VARCHAR NOT "
		                   "NULL,manifest VARCHAR NOT NULL,"
		                   "artifact_bytes BIGINT NOT NULL CHECK(artifact_bytes>=0),state VARCHAR NOT NULL "
		                   "CHECK(state IN ('active','retired','deleting')),PRIMARY KEY(index_root,generation))");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}.ducklake_vortex_generation_refs_v1("
		                   "table_uuid VARCHAR NOT NULL,index_name VARCHAR NOT NULL,index_root VARCHAR NOT "
		                   "NULL,generation VARCHAR NOT NULL,"
		                   "PRIMARY KEY(table_uuid,index_name,index_root,generation))");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}.ducklake_vortex_builds_v1("
		                   "build_id VARCHAR PRIMARY KEY,table_uuid VARCHAR NOT NULL,index_name VARCHAR NOT NULL,"
		                   "expected_revision BIGINT NOT NULL,index_root VARCHAR NOT NULL,generation VARCHAR NOT NULL,"
		                   "workspace VARCHAR NOT NULL,reference_path VARCHAR NOT NULL,state VARCHAR NOT NULL "
		                   "CHECK(state IN ('allocated','building','sealed','published','abandoned','deleting')),"
		                   "keep_generation BOOLEAN NOT NULL,UNIQUE(index_root,generation))");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}.ducklake_vortex_rewrites_v1("
		                   "build_id VARCHAR PRIMARY KEY,table_uuid VARCHAR NOT NULL,source_root VARCHAR NOT NULL,"
		                   "new_path VARCHAR NOT NULL,capture_snapshot BIGINT NOT NULL,new_file_id BIGINT NOT NULL,"
		                   "keep_file BOOLEAN NOT NULL)");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}." +
		                       string(DuckLakeMetadataManager::VortexRetiredSourceTable()) +
		                       "(data_file_id BIGINT PRIMARY KEY)");
		Query(transaction, "CREATE TABLE {METADATA_CATALOG}." +
		                       string(DuckLakeMetadataManager::VortexRewriteOutputTable()) +
		                       "(data_file_id BIGINT NOT NULL,snapshot_id BIGINT NOT NULL,"
		                       "PRIMARY KEY(data_file_id,snapshot_id))");
		CheckInterrupted(owner, caller);
		owner.Commit();
	} catch (...) {
		Rollback(owner);
		throw;
	}
}

vector<vector<Value>> DuckLakeVortexIndex::GenerationStatus(Connection &owner, const string &catalog) {
	try {
		auto &transaction = Begin(owner, catalog);
		Initialized(transaction);
		auto result = Query(
		    transaction,
		    "SELECT g.index_root,g.generation,g.state,g.artifact_bytes,count(r.generation) FROM {METADATA_CATALOG}." +
		        string(GENERATIONS) + " g LEFT JOIN {METADATA_CATALOG}." + GENERATION_REFS +
		        " r ON g.index_root=r.index_root AND g.generation=r.generation "
		        "GROUP BY g.index_root,g.generation,g.state,g.artifact_bytes ORDER BY g.index_root,g.generation");
		vector<vector<Value>> rows;
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				rows.push_back({chunk->GetValue(0, row), chunk->GetValue(1, row), chunk->GetValue(2, row),
				                Value::UBIGINT(chunk->GetValue(3, row).GetValue<idx_t>()),
				                Value::UBIGINT(chunk->GetValue(4, row).GetValue<idx_t>())});
			}
		}
		owner.Commit();
		return rows;
	} catch (...) {
		Rollback(owner);
		throw;
	}
}

string DuckLakeVortexIndex::CollectibleGenerationPredicate(idx_t max_artifact_bytes) {
	return "g.state IN ('retired','deleting') AND g.artifact_bytes<=" + to_string(max_artifact_bytes) +
	       " AND NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}." + GENERATION_REFS +
	       " r WHERE r.index_root=g.index_root AND r.generation=g.generation)";
}

DuckLakeVortexGCResult DuckLakeVortexIndex::Collect(ClientContext &context, const string &catalog,
                                                    idx_t max_generations, idx_t max_artifact_bytes,
                                                    const std::function<void(const string &)> &observe,
                                                    optional_ptr<const DuckLakeVortexCatalogIdentity> identity) {
	if (!max_generations || max_generations > 16 || !max_artifact_bytes || max_artifact_bytes > MAX_ARTIFACTS) {
		throw InvalidInputException("Invalid Vortex collection count or artifact byte budget");
	}
#ifdef _WIN32
	throw NotImplementedException("Native Vortex generation collection is qualified on POSIX paths");
#else
	string generation_path;
	auto check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		if (!generation_path.empty()) {
			CheckDirectoryAccess(context, generation_path);
		}
	};
	check("gc_waiting");
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto admissions = CollectionLock().GetExclusiveLock(interrupt);
	auto publication = PublicationLock().GetExclusiveLock(interrupt);
	check("gc_acquired");
	Connection owner(*context.db);
	DuckLakeVortexGCResult collected;
	try {
		auto &transaction = Begin(owner, catalog, identity);
		Initialized(transaction);
		auto result = Query(transaction, "SELECT index_root,generation,reference,manifest,artifact_bytes,state "
		                                 "FROM {METADATA_CATALOG}." +
		                                     string(GENERATIONS) + " g WHERE " +
		                                     CollectibleGenerationPredicate(max_artifact_bytes) +
		                                     " ORDER BY index_root,generation LIMIT " + to_string(max_generations));
		vector<vector<Value>> entries;
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				vector<Value> entry;
				for (idx_t col = 0; col < 6; col++) {
					entry.push_back(chunk->GetValue(col, row));
				}
				entries.push_back(std::move(entry));
			}
		}
		auto managed = transaction.GetCatalog().DataPath();
		owner.Commit();
		if (!entries.empty()) {
			managed = FileSystem::GetFileSystem(context).ExpandPath(managed);
			while (managed.size() > 1 && managed.back() == '/') {
				managed.pop_back();
			}
			managed = ResolveLocalPath(managed);
		}
		for (auto &entry : entries) {
			auto bytes = entry[4].GetValue<idx_t>();
			if (bytes > max_artifact_bytes - collected.artifact_bytes) {
				break;
			}
			auto root = StringValue::Get(entry[0]);
			if (root == managed || StringUtil::StartsWith(root, managed == "/" ? managed : managed + "/")) {
				throw InvalidInputException("Vortex collection root must be outside managed data");
			}
			auto generation = StringValue::Get(entry[1]);
			auto reference = StringValue::Get(entry[2]);
			auto manifest = StringValue::Get(entry[3]);
			const bool resume = StringValue::Get(entry[5]) == "deleting";
			CheckRelative(generation, true);
			generation_path = LocalChild(root, generation);
			CheckDirectoryAccess(context, generation_path);
			CheckGenerationReference(reference, generation);
			auto plan = Plan(reference, manifest, bytes);
			auto directory = OpenRoot(root, resume);
			auto stored = directory ? OpenDirectory(directory->fd, generation, resume) : nullptr;
			struct stat file_identity;
			if (stored) {
				if (fstat(stored->fd, &file_identity)) {
					throw IOException("Cannot identify registered Vortex generation");
				}
				InspectDirectory(stored->fd, "", plan);
				for (auto &file : plan.files) {
					check("gc_verifying");
					VerifyCollectedFile(stored->fd, file, resume);
				}
			}
			check("gc_validated");
			auto where = GenerationWhere(root, generation);
			auto &mark = Begin(owner, catalog, identity);
			Query(mark, "UPDATE {METADATA_CATALOG}." + string(GENERATIONS) + " SET state='deleting'" + where);
			owner.Commit();
			check("gc_deleting");
			if (stored) {
				for (auto &file : plan.files) {
					check("gc_before_unlink");
					Unlink(stored->fd, file.path, false);
					check("gc_file_deleted");
				}
				for (auto path = plan.directories.rbegin(); path != plan.directories.rend(); ++path) {
					check("gc_before_unlink");
					Unlink(stored->fd, *path, true);
				}
				struct stat current;
				if (fstatat(directory->fd, generation.c_str(), &current, AT_SYMLINK_NOFOLLOW) ||
				    current.st_dev != file_identity.st_dev || current.st_ino != file_identity.st_ino) {
					throw IOException("Registered Vortex directory identity changed during collection");
				}
				check("gc_before_unlink");
				Unlink(directory->fd, generation, true);
			}
			check("gc_files_deleted");
			auto &finish = Begin(owner, catalog, identity);
			Query(finish, "DELETE FROM {METADATA_CATALOG}." + string(GENERATIONS) + where);
			check("gc_before_finish");
			owner.Commit();
			collected.generations++;
			collected.artifact_bytes += bytes;
			check("gc_after_finish");
		}
		auto &remaining = Begin(owner, catalog, identity);
		auto count = Query(remaining, "SELECT count(*) FROM {METADATA_CATALOG}." + string(GENERATIONS) +
		                                  " WHERE state IN ('retired','deleting')");
		collected.remaining = count->Fetch()->GetValue(0, 0).GetValue<idx_t>();
		owner.Commit();
		return collected;
	} catch (...) {
		Rollback(owner);
		throw;
	}
#endif
}

vector<vector<Value>> DuckLakeVortexIndex::BuildStatus(Connection &owner, const string &catalog) {
	if (owner.context->transaction.HasActiveTransaction()) {
		throw InvalidInputException("Vortex build status requires an idle dedicated connection");
	}
	try {
		auto &transaction = Begin(owner, catalog);
		Initialized(transaction);
		auto result =
		    Query(transaction, "SELECT build_id,index_root,generation,workspace,state,keep_generation,"
		                       "expected_revision,reference_path,table_uuid,index_name FROM {METADATA_CATALOG}." +
		                           string(BUILDS) + " ORDER BY build_id");
		vector<vector<Value>> rows;
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				vector<Value> values;
				for (idx_t col = 0; col < 10; col++) {
					values.push_back(col == 6 ? Value::UBIGINT(chunk->GetValue(col, row).GetValue<idx_t>())
					                          : chunk->GetValue(col, row));
				}
				rows.push_back(std::move(values));
			}
		}
		owner.Commit();
		return rows;
	} catch (...) {
		Rollback(owner);
		throw;
	}
}

idx_t DuckLakeVortexIndex::RecoverBuilds(ClientContext &context, const string &catalog, idx_t max_builds,
                                         const std::function<void(const string &)> &observe,
                                         optional_ptr<const DuckLakeVortexCatalogIdentity> identity) {
	if (!max_builds || max_builds > 16) {
		throw InvalidInputException("Invalid Vortex build recovery count budget");
	}
	auto check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
	};
	check("build_recovery_waiting");
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto admissions = CollectionLock().GetExclusiveLock(interrupt);
	auto publication = PublicationLock().GetExclusiveLock(interrupt);
	interrupt();
	Connection owner(*context.db);
	try {
		auto &transaction = Begin(owner, catalog, identity);
		Initialized(transaction);
		auto result =
		    Query(transaction, "SELECT build_id FROM {METADATA_CATALOG}." + string(BUILDS) +
		                           " WHERE state IN ('allocated','building','sealed') ORDER BY build_id LIMIT " +
		                           to_string(max_builds));
		vector<string> ids;
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				ids.push_back(StringValue::Get(chunk->GetValue(0, row)));
			}
		}
		owner.Commit();
		for (auto &id : ids) {
			check("build_recovery_before_reconcile");
			ReconcileBuild(owner, catalog, id, identity);
			check("build_recovery_reconciled");
		}
		interrupt();
		return ids.size();
	} catch (...) {
		Rollback(owner);
		throw;
	}
}

DuckLakeVortexBuildGCResult
DuckLakeVortexIndex::CollectBuilds(ClientContext &context, const string &catalog, idx_t max_builds, idx_t max_bytes,
                                   const std::function<void(const string &)> &observe,
                                   optional_ptr<const DuckLakeVortexCatalogIdentity> identity) {
	if (!max_builds || max_builds > 16 || !max_bytes || max_bytes > MAX_ARTIFACTS) {
		throw InvalidInputException("Invalid Vortex build collection count or byte budget");
	}
#ifdef _WIN32
	throw NotImplementedException("Native Vortex build collection is qualified on POSIX paths");
#else
	vector<string> targets;
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	std::function<void(const string &)> check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		interrupt();
		for (auto &path : targets) {
			CheckDirectoryAccess(context, path);
		}
	};
	check("build_gc_waiting");
	auto admissions = CollectionLock().GetExclusiveLock(interrupt);
	auto publication = PublicationLock().GetExclusiveLock(interrupt);
	check("build_gc_acquired");
	Connection owner(*context.db);
	DuckLakeVortexBuildGCResult collected;
	try {
		auto &transaction = Begin(owner, catalog, identity);
		Initialized(transaction);
		auto result =
		    Query(transaction, "SELECT build_id,index_root,generation,workspace,keep_generation FROM "
		                       "{METADATA_CATALOG}." +
		                           string(BUILDS) +
		                           " WHERE state IN ('published','abandoned','deleting') ORDER BY build_id LIMIT " +
		                           to_string(max_builds));
		vector<vector<Value>> entries;
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				vector<Value> values;
				for (idx_t col = 0; col < 5; col++) {
					values.push_back(chunk->GetValue(col, row));
				}
				entries.push_back(std::move(values));
			}
		}
		auto managed = transaction.GetCatalog().DataPath();
		owner.Commit();
		if (!entries.empty()) {
			managed = FileSystem::GetFileSystem(context).ExpandPath(managed);
			while (managed.size() > 1 && managed.back() == '/') {
				managed.pop_back();
			}
			managed = ResolveLocalPath(managed);
		}
		idx_t remaining = max_bytes;
		for (auto &entry : entries) {
			auto id = StringValue::Get(entry[0]);
			auto root = StringValue::Get(entry[1]);
			auto generation = StringValue::Get(entry[2]);
			auto workspace = StringValue::Get(entry[3]);
			CheckRelative(id, true);
			if (generation != "generation-" + id || workspace != LocalChild(root, ".build-" + id) || root == managed ||
			    StringUtil::StartsWith(root, managed == "/" ? managed : managed + "/")) {
				throw InvalidInputException("Registered Vortex build namespace mismatch");
			}
			auto &inspect = Begin(owner, catalog, identity);
			bool keep = entry[4].GetValue<bool>() || PublishedGeneration(inspect, root, generation);
			string source_root, source_name;
			bool keep_source = true;
			auto rewrite = Query(inspect, "SELECT source_root,new_path,keep_file FROM {METADATA_CATALOG}." +
			                                  string(REWRITES) + " WHERE build_id=" + Value(id).ToSQLString());
			auto rewrite_row = rewrite->Fetch();
			if (rewrite_row && rewrite_row->size()) {
				source_root = StringValue::Get(rewrite_row->GetValue(0, 0));
				source_name = RewriteSourceName(id);
				auto source_path = StringValue::Get(rewrite_row->GetValue(1, 0));
				if ((source_root != managed &&
				     !StringUtil::StartsWith(source_root, managed == "/" ? managed : managed + "/")) ||
				    source_path != LocalChild(source_root, source_name)) {
					throw InvalidInputException("Registered Vortex rewrite source namespace mismatch");
				}
				auto references = Query(
				    inspect, "SELECT count(*) FROM {METADATA_CATALOG}.ducklake_data_file WHERE path=" +
				                 Value(source_path).ToSQLString() + " OR path=" + Value(source_name).ToSQLString() +
				                 " OR path LIKE " + Value("%/" + source_name).ToSQLString());
				keep_source = keep || rewrite_row->GetValue(2, 0).GetValue<bool>() ||
				              references->Fetch()->GetValue(0, 0).GetValue<idx_t>() != 0;
			}
			targets = {workspace};
			if (!keep) {
				targets.push_back(LocalChild(root, generation));
			}
			CheckBuildOwnership(inspect, root, generation, targets);
			for (auto &target : targets) {
				CheckCollectibleDirectory(target, managed);
			}
			owner.Commit();
			check("build_gc_before_inspect");
			auto directory = OpenRoot(root, true);
			CollectionPlan plan;
			if (directory) {
				vector<string> paths = {".build-" + id};
				if (!keep) {
					paths.push_back(generation);
				}
				for (auto &path : paths) {
					auto child = OpenDirectory(directory->fd, path, true);
					if (child) {
						plan.directories.insert(path);
						InspectBuild(child->fd, path, plan, check);
					}
				}
			}
			check("build_gc_validated");
			auto &mark = Begin(owner, catalog, identity);
			Query(mark, "UPDATE {METADATA_CATALOG}." + string(BUILDS) + " SET state='deleting',keep_generation=" +
			                string(keep ? "true" : "false") + " WHERE build_id=" + Value(id).ToSQLString());
			if (!source_root.empty()) {
				Query(mark, "UPDATE {METADATA_CATALOG}." + string(REWRITES) + " SET keep_file=" +
				                string(keep_source ? "true" : "false") + " WHERE build_id=" + Value(id).ToSQLString());
			}
			owner.Commit();
			check("build_gc_deleting");
			bool complete = true;
			if (directory) {
				unique_ptr<DuckLakeVortexCollectionLock::Key> source_admission;
				if (!source_root.empty()) {
					// Keep the managed link stable while counting and releasing private links.
					source_admission = DuckLakeVortexReadView::AdmissionLock().GetSharedLock(interrupt);
				}
				if (!source_root.empty() && !keep_source) {
					RemoveLinkedRewriteSource(context, directory->fd, ".build-" + id, source_root, source_name, check);
				}
				for (auto &file : plan.files) {
					check("build_gc_before_unlink");
					if (!RemoveBuildFile(directory->fd, file, remaining, collected.bytes, check)) {
						complete = false;
						break;
					}
				}
				if (complete) {
					for (auto path = plan.directories.rbegin(); path != plan.directories.rend(); ++path) {
						check("build_gc_before_unlink");
						Unlink(directory->fd, *path, true);
					}
				}
			}
			if (!complete) {
				break;
			}
			check("build_gc_files_deleted");
			auto &finish = Begin(owner, catalog, identity);
			Query(finish,
			      "DELETE FROM {METADATA_CATALOG}." + string(REWRITES) + " WHERE build_id=" + Value(id).ToSQLString());
			Query(finish,
			      "DELETE FROM {METADATA_CATALOG}." + string(BUILDS) + " WHERE build_id=" + Value(id).ToSQLString());
			check("build_gc_before_finish");
			owner.Commit();
			collected.builds++;
			check("build_gc_after_finish");
		}
		auto &finish = Begin(owner, catalog, identity);
		auto count = Query(finish, "SELECT count(*) FROM {METADATA_CATALOG}." + string(BUILDS));
		collected.remaining = count->Fetch()->GetValue(0, 0).GetValue<idx_t>();
		owner.Commit();
		return collected;
	} catch (...) {
		Rollback(owner);
		throw;
	}
#endif
}

DuckLakeVortexIndex DuckLakeVortexIndex::ParseSegments(const string &reference, const string &uuid, idx_t field_id) {
	return ParseCatalogReference(reference, uuid, field_id);
}

bool DuckLakeVortexIndex::ReferencesSource(DuckLakeTransaction &transaction, const string &path) {
	auto result = Query(transaction, "SELECT table_uuid,reference FROM {METADATA_CATALOG}.ducklake_vortex_indexes_v1");
	auto &context = *transaction.GetConnection().context;
	auto key = SourcePathIdentity(context, path);
	while (auto chunk = result->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			auto reference = StringValue::Get(chunk->GetValue(1, row));
			Parsed parsed(reference);
			auto index =
			    ParseSegments(reference, StringValue::Get(chunk->GetValue(0, row)), Number(parsed.Root(), "field_id"));
			for (auto &file : index.files) {
				if (MatchesSourcePath(context, file.uri, key)) {
					return true;
				}
			}
		}
	}
	return false;
}

void DuckLakeVortexIndex::RetireTableMetadata(DuckLakeTransaction &transaction, const string &table_uuid) {
	Initialized(transaction);
	auto where = " WHERE table_uuid COLLATE C=" + Value(table_uuid).ToSQLString();
	for (auto name : {BUILDS, REWRITES}) {
		if (Query(transaction, "SELECT 1 FROM {METADATA_CATALOG}." + string(name) + where + " LIMIT 1")->Fetch()) {
			throw InvalidInputException("Recover and collect Vortex build/rewrite ownership before table retirement");
		}
	}
	auto rows = Query(transaction,
	                  "SELECT DISTINCT r.index_root COLLATE C,r.generation COLLATE C,g.state FROM {METADATA_CATALOG}." +
	                      string(GENERATION_REFS) + " r LEFT JOIN {METADATA_CATALOG}." + string(GENERATIONS) +
	                      " g ON r.index_root COLLATE C=g.index_root AND r.generation COLLATE C=g.generation WHERE "
	                      "r.table_uuid COLLATE C=" +
	                      Value(table_uuid).ToSQLString());
	vector<std::pair<string, string>> generations;
	while (auto chunk = rows->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			if (chunk->GetValue(2, row).IsNull() || StringValue::Get(chunk->GetValue(2, row)) != "active") {
				throw InvalidInputException("Vortex table retirement found invalid generation ownership");
			}
			generations.emplace_back(StringValue::Get(chunk->GetValue(0, row)),
			                         StringValue::Get(chunk->GetValue(1, row)));
		}
	}
	Query(transaction, "DELETE FROM {METADATA_CATALOG}." + string(GENERATION_REFS) + where);
	Query(transaction, "DELETE FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) + where);
	auto &catalog = transaction.GetCatalog();
	if (transaction.GetConnection().TableInfo(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(),
	                                          DYNAMIC_HEADS)) {
		Query(transaction, "DELETE FROM {METADATA_CATALOG}." + string(DYNAMIC_HEADS) + where);
	}
	RetireUnreferencedGenerations(transaction, generations);
}

bool DuckLakeVortexIndex::HasSegments(DuckLakeTransaction &transaction, const string &table_uuid) {
	auto result = Query(transaction, "SELECT reference FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) +
	                                     " WHERE table_uuid COLLATE C=" + Value(table_uuid).ToSQLString());
	while (auto chunk = result->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			auto reference = StringValue::Get(chunk->GetValue(0, row));
			if (!ParseCatalogReference(reference, table_uuid, optional_idx()).segments.empty()) {
				return true;
			}
		}
	}
	return false;
}

DuckLakeVortexIndex DuckLakeVortexIndex::Lookup(DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
                                                const string &name) {
	Name(name);
	Initialized(transaction);
	auto result =
	    Query(transaction, "SELECT revision,index_root,reference FROM {METADATA_CATALOG}.ducklake_vortex_indexes_v1 "
	                       "WHERE table_uuid COLLATE C=" +
	                           Value(table.GetTableUUID()).ToSQLString() +
	                           " AND index_name COLLATE C=" + Value(name).ToSQLString());
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() != 1) {
		throw InvalidInputException("No published Vortex index with the requested name");
	}
	auto &field = table.GetFieldId(vector<string> {"embedding"});
	if (field.Type() != LogicalType::LIST(LogicalType::FLOAT)) {
		throw InvalidInputException("Published vector field type mismatch");
	}
	auto index =
	    ParseSegments(StringValue::Get(chunk->GetValue(2, 0)), table.GetTableUUID(), field.GetFieldIndex().index);
	index.name = name;
	index.revision = chunk->GetValue(0, 0).GetValue<idx_t>();
	if (index.root != StringValue::Get(chunk->GetValue(1, 0))) {
		throw InvalidInputException("Vortex catalog root mismatch");
	}
	if (!index.revision || index.root.empty()) {
		throw InvalidInputException("Invalid published Vortex index record");
	}
	return index;
}

void DuckLakeVortexIndex::ValidateCoverage(const vector<DuckLakeVortexIndexFile> &current) const {
	for (auto &indexed : files) {
		auto found = std::find_if(current.begin(), current.end(),
		                          [&](const DuckLakeVortexIndexFile &file) { return file.id == indexed.id; });
		if (found == current.end() || found->uri != indexed.uri || found->version != indexed.version ||
		    found->row_count != indexed.row_count) {
			throw InvalidInputException("Referenced Vortex index file is absent or its identity changed");
		}
	}
}

vector<DuckLakeVortexIndexFile> DuckLakeVortexIndex::SelectedFiles(const vector<string> &generations) const {
	if (generations.size() != 2 || generations[0].empty() || generations[0] == generations[1]) {
		throw InvalidInputException("Vortex merge requires two distinct ready generations");
	}
	vector<DuckLakeVortexIndexFile> selected;
	idx_t found = 0;
	for (auto &segment : segments) {
		if (std::find(generations.begin(), generations.end(), segment.generation) != generations.end()) {
			found++;
			selected.insert(selected.end(), segment.files.begin(), segment.files.end());
		}
	}
	if (found != generations.size()) {
		throw TransactionException("Vortex merge selected generation is no longer ready");
	}
	std::sort(selected.begin(), selected.end(),
	          [](const DuckLakeVortexIndexFile &a, const DuckLakeVortexIndexFile &b) { return a.id < b.id; });
	return selected;
}

vector<string> DuckLakeVortexIndex::SmallestSegments() const {
	if (segments.size() != MAX_SEGMENTS) {
		throw InvalidInputException("Vortex automatic merge requires a full segment set");
	}
	vector<std::pair<idx_t, string>> sizes;
	for (auto &segment : segments) {
		idx_t rows = 0;
		for (auto &file : segment.files) {
			rows += file.row_count;
		}
		sizes.emplace_back(rows, segment.generation);
	}
	std::sort(sizes.begin(), sizes.end());
	return {sizes[0].second, sizes[1].second};
}

bool DuckLakeVortexIndex::CoversFile(DuckLakeTransaction &transaction, DuckLakeTableEntry &table, idx_t file_id) {
	auto &catalog = transaction.GetCatalog();
	if ((!catalog.MetadataType().empty() && catalog.MetadataType() != "duckdb") ||
	    !transaction.GetConnection().TableInfo(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(),
	                                           CATALOG_TABLE)) {
		return false;
	}
	auto records = Query(transaction, "SELECT reference FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) +
	                                      " WHERE table_uuid=" + Value(table.GetTableUUID()).ToSQLString());
	while (auto chunk = records->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			auto index =
			    ParseCatalogReference(StringValue::Get(chunk->GetValue(0, row)), table.GetTableUUID(), optional_idx());
			for (auto &file : index.files) {
				if (file.id == file_id) {
					return true;
				}
			}
		}
	}
	return false;
}

void DuckLakeVortexIndex::CheckFileRetirements(ClientContext &context, DuckLakeTransaction &transaction) {
	if (!transaction.HasDroppedFiles()) {
		return;
	}
	auto &catalog = transaction.GetCatalog();
	if (!catalog.MetadataType().empty() && catalog.MetadataType() != "duckdb") {
		return;
	}
	auto identity = ResolveCatalog(context, catalog.GetName(), false, "Vortex file retirement");
	CheckCatalogIdentity(transaction, identity);
	Connection reader(*context.db);
	try {
		auto &fresh = Begin(reader, catalog.GetName(), &identity);
		for (auto id : transaction.GetTablesDeletedFrom()) {
			auto entry = fresh.GetCatalog().GetEntryById(fresh, fresh.GetSnapshot(), id);
			if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
				continue;
			}
			auto &table = entry->Cast<DuckLakeTableEntry>();
			for (auto &file : transaction.GetDroppedFiles()) {
				if (CoversFile(fresh, table, file.second.index)) {
					throw TransactionException(
					    "Indexed Vortex source cannot be retired without atomic index publication");
				}
			}
		}
		reader.Commit();
	} catch (...) {
		Rollback(reader);
		throw;
	}
}

string DuckLakeVortexIndex::Publication() const {
	Parsed parsed(reference);
	return Text(parsed.Root(), "publication");
}

DuckLakeVortexIndex DuckLakeVortexIndex::RetireEmpty(
    ClientContext &context, const string &catalog, const string &schema, const string &table_name, const string &name,
    const string &selected, idx_t expected_revision, const std::function<void(const string &)> &observe,
    const string &optimizer_run_id, optional_ptr<const DuckLakeVortexCatalogIdentity> expected_catalog) {
	Name(name);
	if (selected.empty() || expected_revision >= idx_t(NumericLimits<int64_t>::Maximum())) {
		throw InvalidInputException("Invalid Vortex retirement arguments");
	}
	auto identity = ResolveCatalog(context, catalog, true, "Vortex retirement", expected_catalog);
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto guard = CollectionLock().GetSharedLock(interrupt);
	Connection source(*context.db);
	auto plan = source.context->registered_state->GetOrCreate<DuckLakeVortexRewriteState>("ducklake_vortex_rewrite");
	plan->retire = true;
	plan->caller = context;
	plan->identity = identity;
	plan->catalog = catalog;
	plan->selected = selected;
	plan->optimizer_run_id = optimizer_run_id;
	plan->build_id = optimizer_run_id.empty() ? UUID::ToString(UUID::GenerateRandomUUID()) : optimizer_run_id;
	if (UUID::ToString(UUID::FromString(plan->build_id)) != plan->build_id) {
		throw InvalidInputException("Invalid Vortex retirement publication identity");
	}
	plan->check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		CheckInterrupted(source, context);
	};
	bool committed = false;
	try {
		auto &transaction = Begin(source, catalog, &identity);
		auto entry = transaction.GetCatalog().GetEntry(*source.context, CatalogType::TABLE_ENTRY, schema, table_name,
		                                               OnEntryNotFound::THROW_EXCEPTION);
		auto &table = entry->Cast<DuckLakeTableEntry>();
		plan->schema = table.schema.name;
		plan->table = table.name;
		plan->table_uuid = table.GetTableUUID();
		plan->table_id = table.GetTableId().index;
		plan->before = Lookup(transaction, table, name);
		if (plan->before.revision != expected_revision) {
			throw TransactionException("Vortex retirement publication revision conflict");
		}
		vector<DuckLakeVortexIndexSegment> remaining;
		for (auto &segment : plan->before.segments) {
			if (segment.generation == selected) {
				plan->selected_files = segment.files;
			} else {
				remaining.push_back(segment);
			}
		}
		if (plan->selected_files.empty()) {
			throw InvalidInputException("Vortex retirement selected generation is not ready");
		}
		plan->input_identity = RewriteInputs(context, transaction, table, *plan).identity;
		plan->candidate = plan->before;
		plan->candidate.revision = expected_revision + 1;
		Compose(plan->candidate, std::move(remaining), plan->table_uuid, plan->build_id);
		for (auto &file : plan->selected_files) {
			plan->replaced.push_back(file.id);
			transaction.DropFile(table.GetTableId(), DataFileIndex(file.id), file.uri);
		}
		plan->check("retire_candidate_ready");
		source.Commit();
		committed = true;
		plan->check("retire_after_commit");
		return plan->candidate;
	} catch (...) {
		if (committed) {
			throw IOException("Vortex retirement committed but acknowledgement failed; inspect catalog before retry");
		}
		Rollback(source);
		throw;
	}
}

string DuckLakeVortexIndex::ToJSON() const {
	ViewJSON json;
	Parsed parsed(reference);
	auto value = json.Object();
	json.Text(value, "name", name);
	json.Number(value, "revision", revision);
	json.Text(value, "root", root);
	json.Add(value, "reference", yyjson_val_mut_copy(json.doc.get(), parsed.Root()));
	return json.Finish(value);
}

DuckLakeVortexIndex DuckLakeVortexIndex::BuildAndPublish(
    ClientContext &context, const string &catalog_name, const string &schema, const string &table_name,
    const string &name, const string &reference_path, uint32_t dimension, idx_t expected_revision,
    const std::function<void(const string &)> &observe, const string &expected_table_uuid,
    optional_idx expected_field_id, DuckLakeVortexIndexOperation operation, const vector<string> &merge_generations,
    optional_ptr<const DuckLakeVortexCatalogIdentity> expected_catalog) {
	Name(name);
	const bool merge = operation == DuckLakeVortexIndexOperation::MERGE;
	const bool select_index = operation != DuckLakeVortexIndexOperation::REPLACE;
	if ((!dimension && !merge) || dimension > 4096 || reference_path.empty() || reference_path.size() > 65536 ||
	    reference_path.find('\0') != string::npos || expected_revision > idx_t(NumericLimits<int64_t>::Maximum())) {
		throw InvalidInputException("Invalid Vortex build dimension, reference or revision");
	}
	if (!merge && !merge_generations.empty()) {
		throw InvalidInputException("Only a Vortex merge can select generations");
	}
	if (observe) {
		observe("before_build");
	}
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto collection = CollectionLock().GetSharedLock(interrupt);
	Connection owner(*context.db);
	auto id = UUID::ToString(UUID::GenerateRandomUUID());
	auto generation = "generation-" + id;
	string root, workspace;
	bool registered = false;
	DuckLakeVortexCatalogIdentity identity {};
	std::function<void(const string &)> check = [&](const string &stage) {
		if (registered && stage == "generation_sealed") {
			BuildState(owner, catalog_name, id, "sealed", &identity);
		}
		if (observe) {
			observe(stage);
		}
		interrupt();
		if (!root.empty()) {
			CheckBuildDirectoryAccess(context, root);
		}
	};
	try {
		// Take the metadata snapshot after all preceding namespace claims have committed.
		auto registration = PublicationLock().GetExclusiveLock(interrupt);
		auto &transaction = Begin(owner, catalog_name, expected_catalog);
		identity = BoundCatalogIdentity(transaction);
		Initialized(transaction);
		auto &catalog = transaction.GetCatalog();
		auto entry = catalog.GetEntry(*owner.context, CatalogType::TABLE_ENTRY, schema, table_name,
		                              OnEntryNotFound::THROW_EXCEPTION);
		auto &table = entry->Cast<DuckLakeTableEntry>();
		auto table_uuid = table.GetTableUUID();
		if ((!expected_table_uuid.empty() && table_uuid != expected_table_uuid) ||
		    (expected_field_id.IsValid() &&
		     table.GetFieldId(vector<string> {"embedding"}).GetFieldIndex().index != expected_field_id.GetIndex())) {
			throw InvalidInputException("Vortex optimizer table or vector field identity changed");
		}
		if (select_index) {
			auto previous = Lookup(transaction, table, name);
			if (dimension && previous.dimension != dimension) {
				throw InvalidInputException("Vortex segment dimension mismatch");
			}
			dimension = previous.dimension;
			if (previous.revision != expected_revision) {
				throw TransactionException("Vortex index publication revision conflict");
			}
			if (merge) {
				previous.SelectedFiles(merge_generations);
			}
		}
		auto &fs = FileSystem::GetFileSystem(context);
		if (!fs.IsPathAbsolute(reference_path)) {
			throw InvalidInputException("Vortex build reference must be absolute");
		}
		auto separator = reference_path.find_last_of('/');
		root = Canonical(reference_path.substr(0, separator == 0 ? 1 : separator));
		CheckBuildDirectoryAccess(context, root);
		CheckBuildReferenceWriteAccess(fs, reference_path);
		if (reference_path.back() == '/' || fs.FileExists(reference_path)) {
			throw InvalidInputException("Build reference must be new, canonical and outside the managed data path");
		}
		auto managed = fs.ExpandPath(catalog.DataPath());
		while (managed.size() > 1 && managed.back() == '/') {
			managed.pop_back();
		}
		managed = ResolveLocalPath(managed, "Vortex index build requires materialized Vortex files");
		OutsideManagedDataPath(root, managed);
		workspace = LocalChild(root, ".build-" + id);
		auto generation_path = LocalChild(root, generation);
		CheckCollectibleDirectory(workspace, managed);
		CheckCollectibleDirectory(generation_path, managed);
		CheckBuildOwnership(transaction, root, generation, {workspace, generation_path, reference_path});
		if (fs.DirectoryExists(workspace) || fs.FileExists(workspace) || fs.DirectoryExists(generation_path) ||
		    fs.FileExists(generation_path) || fs.DirectoryExists(reference_path)) {
			throw InvalidInputException("Planned Vortex build namespace already exists");
		}
#ifndef _WIN32
		auto directory = OpenRoot(root, false);
#else
		throw NotImplementedException("Native Vortex builds are qualified on POSIX paths");
#endif
		Query(transaction, "INSERT INTO {METADATA_CATALOG}." + string(BUILDS) + " VALUES(" + Value(id).ToSQLString() +
		                       "," + Value(table_uuid).ToSQLString() + "," + Value(name).ToSQLString() + "," +
		                       to_string(expected_revision) + "," + Value(root).ToSQLString() + "," +
		                       Value(generation).ToSQLString() + "," + Value(workspace).ToSQLString() + "," +
		                       Value(reference_path).ToSQLString() + ",'allocated',false)");
		CheckInterrupted(owner, context);
		owner.Commit();
		registered = true;
		registration.reset();
		check("build_allocated");
#ifndef _WIN32
		if (mkdirat(directory->fd, (".build-" + id).c_str(), 0700)) {
			throw IOException("Cannot create exclusive native Vortex build workspace");
		}
		SyncDirectory(directory->fd);
		directory.reset();
#endif
		check("build_workspace_created");
		BuildState(owner, catalog_name, id, "building", &identity);
		DuckLakeVortexViewOptions options {catalog_name,
		                                   schema,
		                                   table_name,
		                                   select_index ? 0 : dimension,
		                                   MAX_ARTIFACTS,
		                                   100000,
		                                   select_index ? name : ""};
		options.unindexed_only = operation == DuckLakeVortexIndexOperation::APPEND;
		options.merge_generations = merge_generations;
		options.expected_table_uuid = table_uuid;
		options.expected_field_id = expected_field_id;
		check("before_build_capture");
		auto view = DuckLakeVortexReadView::AcquireBuild(owner, options, check, &context, identity);
		BuildNative(context, view, reference_path, generation, workspace, check);
		check("before_build_publish");
		return Publish(owner, catalog_name, schema, table_name, name, reference_path, expected_revision, context, check,
		               operation, merge_generations, &identity);
	} catch (...) {
		auto error = std::current_exception();
		Rollback(owner);
		if (registered) {
			try {
				ReconcileBuild(owner, catalog_name, id, &identity);
			} catch (const std::exception &failure) {
				throw IOException(
				    "Native Vortex build failed and ownership reconciliation failed: %s; inspect build status",
				    failure.what());
			}
		}
		std::rethrow_exception(error);
	}
}

DuckLakeVortexIndex DuckLakeVortexIndex::Rewrite(ClientContext &context, const string &catalog_name,
                                                 const string &schema, const string &table_name, const string &name,
                                                 const string &selected, const string &reference_path,
                                                 idx_t expected_revision,
                                                 const std::function<void(const string &)> &observe,
                                                 const string &optimizer_run_id, DuckLakeVortexRewriteMode mode,
                                                 optional_ptr<const DuckLakeVortexCatalogIdentity> expected_catalog) {
	Name(name);
	const bool to_f = mode == DuckLakeVortexRewriteMode::FILES;
	const bool prune = mode == DuckLakeVortexRewriteMode::PRUNE;
	if (selected.empty() || (to_f ? !reference_path.empty() : reference_path.empty()) ||
	    reference_path.size() > 65536 || reference_path.find('\0') != string::npos ||
	    expected_revision >= idx_t(NumericLimits<int64_t>::Maximum())) {
		throw InvalidInputException("Invalid Vortex rewrite arguments");
	}
	auto identity =
	    ResolveCatalog(context, catalog_name, true, prune ? "Vortex prune" : "Vortex rewrite", expected_catalog);
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto guard = CollectionLock().GetSharedLock(interrupt);
	interrupt();
	Connection source(*context.db), owner(*context.db);
	auto plan = source.context->registered_state->GetOrCreate<DuckLakeVortexRewriteState>("ducklake_vortex_rewrite");
	plan->caller = context;
	plan->identity = identity;
	plan->catalog = catalog_name;
	plan->selected = selected;
	plan->reference = reference_path;
	plan->to_f = to_f;
	plan->prune = prune;
	plan->optimizer_run_id = optimizer_run_id;
	plan->build_id = prune && !optimizer_run_id.empty() ? optimizer_run_id : UUID::ToString(UUID::GenerateRandomUUID());
	if (prune && UUID::ToString(UUID::FromString(plan->build_id)) != plan->build_id) {
		throw InvalidInputException("Invalid Vortex prune publication identity");
	}
	auto generation = "generation-" + plan->build_id;
	bool registered = false, committed = false;
	plan->check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		CheckInterrupted(source, context);
	};
	try {
		auto &transaction = Begin(source, catalog_name, &identity);
		Initialized(transaction);
		auto snapshot = transaction.GetSnapshot();
		plan->snapshot_id = snapshot.snapshot_id;
		plan->schema_version = snapshot.schema_version;
		plan->new_file_id = snapshot.next_file_id;
		auto &catalog = transaction.GetCatalog();
		auto &table =
		    catalog.GetEntry<TableCatalogEntry>(*source.context, schema, table_name).Cast<DuckLakeTableEntry>();
		plan->schema = table.schema.name;
		plan->table = table.name;
		plan->table_uuid = table.GetTableUUID();
		plan->table_id = table.GetTableId().index;
		plan->before = Lookup(transaction, table, name);
		if (plan->before.revision != expected_revision) {
			throw TransactionException("Vortex rewrite publication revision conflict");
		}
		for (auto &segment : plan->before.segments) {
			if (segment.generation == selected) {
				plan->selected_files = segment.files;
			}
		}
		if (plan->selected_files.empty()) {
			throw InvalidInputException("Vortex rewrite selected generation is not ready");
		}
		auto input = RewriteInputs(context, transaction, table, *plan);
		plan->input_identity = std::move(input.identity);
		auto aliases = Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}." + string(CATALOG_TABLE) +
		                                      " WHERE table_uuid=" + Value(plan->table_uuid).ToSQLString());
		if (aliases->Fetch()->GetValue(0, 0).GetValue<idx_t>() != 1) {
			throw InvalidInputException("Vortex rewrite requires one named index for the table");
		}
		if (!transaction.GetConnection().TableInfo(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(),
		                                           "ducklake_vortex_write_budgets_v1")) {
			throw InvalidInputException("Vortex rewrite requires an installed write budget");
		}
		auto budget = Query(transaction, "SELECT count(*) FROM {METADATA_CATALOG}.ducklake_vortex_write_budgets_v1"
		                                 " WHERE table_uuid=" +
		                                     Value(plan->table_uuid).ToSQLString() +
		                                     " AND index_name=" + Value(name).ToSQLString());
		if (budget->Fetch()->GetValue(0, 0).GetValue<idx_t>() != 1) {
			throw InvalidInputException("Vortex rewrite requires an installed write budget for this index");
		}
		if (to_f) {
			if (!input.visible_rows || input.visible_rows >= MIN_BUILD_ROWS) {
				throw InvalidInputException("Vortex F rewrite requires 1..64 visible rows");
			}
			DuckLakeVortexOptimizer::CheckRewriteToF(context, *plan, input.visible_rows, input.source_bytes);
		} else if (prune) {
			plan->replaced = std::move(input.empty_files);
			for (auto &file : plan->selected_files) {
				if (std::find(plan->replaced.begin(), plan->replaced.end(), file.id) != plan->replaced.end()) {
					transaction.DropFile(table.GetTableId(), DataFileIndex(file.id), file.uri);
				}
			}
		}
		auto &fs = FileSystem::GetFileSystem(context);
		auto root = plan->before.root;
		if (!to_f) {
			if (!fs.IsPathAbsolute(reference_path) || reference_path.back() == '/' || fs.FileExists(reference_path) ||
			    fs.DirectoryExists(reference_path)) {
				throw InvalidInputException("Vortex rewrite requires a new absolute reference path");
			}
			root =
			    reference_path.substr(0, reference_path.find_last_of('/') == 0 ? 1 : reference_path.find_last_of('/'));
			CheckBuildReferenceWriteAccess(fs, reference_path);
		}
		root = Canonical(root);
		CheckBuildDirectoryAccess(context, root);
		auto managed = fs.ExpandPath(catalog.DataPath());
		while (managed.size() > 1 && managed.back() == '/') {
			managed.pop_back();
		}
		managed = Canonical(managed);
		if (!to_f) {
			OutsideManagedDataPath(reference_path, managed);
		}
		auto source_root = fs.ExpandPath(table.DataPath());
		while (source_root.size() > 1 && source_root.back() == '/') {
			source_root.pop_back();
		}
		plan->source_root = Canonical(source_root);
		if (plan->source_root != managed &&
		    !StringUtil::StartsWith(plan->source_root, managed == "/" ? managed : managed + "/")) {
			throw InvalidInputException("Vortex rewrite requires a managed table data path");
		}
#ifndef _WIN32
		auto root_fd = OpenRoot(root, false);
		unique_ptr<Descriptor> source_fd;
		string source_name;
		auto generation_path = LocalChild(root, generation);
		plan->workspace = LocalChild(root, ".build-" + plan->build_id);
		if (!prune) {
			CheckBuildDirectoryAccess(context, plan->source_root);
			source_fd = OpenRoot(plan->source_root, false);
			source_name = RewriteSourceName(plan->build_id);
			plan->private_path = LocalChild(plan->workspace, "rewrite.vortex");
			plan->new_path = LocalChild(plan->source_root, source_name);
		}
		CheckCollectibleDirectory(plan->workspace, managed);
		CheckCollectibleDirectory(generation_path, managed);
		{
			auto publication = PublicationLock().GetExclusiveLock(interrupt);
			auto &allocation = Begin(owner, catalog_name, &identity);
			CheckRewriteIndex(allocation, allocation.GetSnapshot(), *plan, "allocation");
			vector<string> paths {plan->workspace, generation_path};
			if (!to_f) {
				paths.push_back(reference_path);
			}
			CheckBuildOwnership(allocation, root, generation, paths);
			for (auto &path : {plan->workspace, generation_path, plan->new_path}) {
				if (!path.empty() && (fs.FileExists(path) || fs.DirectoryExists(path))) {
					throw InvalidInputException("Vortex rewrite owned namespace already exists");
				}
			}
			Query(allocation, "INSERT INTO {METADATA_CATALOG}." + string(BUILDS) + " VALUES(" +
			                      Value(plan->build_id).ToSQLString() + "," + Value(plan->table_uuid).ToSQLString() +
			                      "," + Value(name).ToSQLString() + "," + to_string(expected_revision) + "," +
			                      Value(root).ToSQLString() + "," + Value(generation).ToSQLString() + "," +
			                      Value(plan->workspace).ToSQLString() + "," + Value(reference_path).ToSQLString() +
			                      ",'allocated',false)");
			if (!prune) {
				Query(allocation,
				      "INSERT INTO {METADATA_CATALOG}." + string(REWRITES) + " VALUES(" +
				          Value(plan->build_id).ToSQLString() + "," + Value(plan->table_uuid).ToSQLString() + "," +
				          Value(plan->source_root).ToSQLString() + "," + Value(plan->new_path).ToSQLString() + "," +
				          to_string(plan->snapshot_id) + "," + to_string(plan->new_file_id) + ",false)");
			}
			CheckInterrupted(owner, context);
			owner.Commit();
			registered = true;
		}
		plan->check("rewrite_allocated");
		CheckBuildDirectoryAccess(context, root);
		if (mkdirat(root_fd->fd, (".build-" + plan->build_id).c_str(), 0700)) {
			throw IOException("Cannot create Vortex rewrite workspace");
		}
		SyncDirectory(root_fd->fd);
		auto work_fd = OpenDirectory(root_fd->fd, ".build-" + plan->build_id, false);
		BuildState(owner, catalog_name, plan->build_id, "building", &identity);
		plan->check("rewrite_before_copy");
		if (!prune) {
			{
				auto admission = DuckLakeVortexReadView::AdmissionLock().GetSharedLock(interrupt);
				CheckInterrupted(source, context);
				auto result = source.Query("SELECT * FROM ducklake_rewrite_data_files(" +
				                           Value(catalog_name).ToSQLString() + "," + Value(table_name).ToSQLString() +
				                           ",schema=>" + Value(schema).ToSQLString() + ",delete_threshold=>0)");
				if (result->HasError()) {
					result->ThrowError();
				}
			}
			if (plan->copy_plans != 1 || plan->replaced.empty() || !plan->new_rows ||
			    !transaction.GetNewNameMaps().name_maps.empty()) {
				throw InvalidInputException("Vortex rewrite requires one nonempty compaction without new name maps");
			}
		}
		if (to_f) {
			set<idx_t> selected_ids, replaced_ids(plan->replaced.begin(), plan->replaced.end());
			for (auto &file : plan->selected_files) {
				selected_ids.insert(file.id);
			}
			if (plan->new_rows != input.visible_rows || replaced_ids != selected_ids) {
				throw InvalidInputException(
				    "Vortex F rewrite must replace the complete selected B and preserve visible rows");
			}
		}
		// Never mix staged input entries with the native builder's scratch and generation.
		for (auto &input : plan->staged_inputs) {
			CheckInterrupted(source, context);
			fs.RemoveFile(input);
		}
		CheckBuildDirectoryAccess(context, plan->workspace);
		SyncDirectory(work_fd->fd);
		plan->staged_inputs.clear();
		plan->check("rewrite_written");
		DuckLakeVortexReadView view;
		const std::function<void(const string &)> check_native_paths = [&](const string &stage) {
			plan->check(stage);
			CheckBuildDirectoryAccess(context, root);
			CheckDirectoryAccess(context, plan->workspace);
			CheckDirectoryAccess(context, generation_path);
		};
		unique_ptr<NativeBuildInput> build;
		std::unique_ptr<DuckLakeVortexPrepared, decltype(&ducklake_vortex_prepare_free)> prepared(
		    nullptr, ducklake_vortex_prepare_free);
		if (to_f) {
			plan->output_version = Hash(Read(fs, plan->private_path, MAX_ARTIFACTS, false));
			plan->bind = [&](idx_t) {
				vector<DuckLakeVortexIndexSegment> segments;
				for (auto &segment : plan->before.segments) {
					if (segment.generation != selected) {
						segments.push_back(segment);
					}
				}
				plan->candidate = plan->before;
				plan->candidate.revision++;
				Compose(plan->candidate, std::move(segments), plan->table_uuid,
				        optimizer_run_id.empty() ? plan->build_id : optimizer_run_id);
				plan->check("rewrite_f_bound");
			};
		} else {
			view.managed_data_path = managed;
			ViewJSON json;
			auto admission = json.Object(), capture = json.Object(), business = json.Object(), inventory = json.Array();
			json.Number(admission, "format_version", 1);
			json.Add(admission, "capture", capture);
			json.Number(capture, "format_version", 1);
			json.Text(capture, "table_uuid", plan->table_uuid);
			json.Number(capture, "snapshot_id", plan->snapshot_id + 1);
			json.Number(capture, "schema_version", plan->schema_version);
			json.Number(capture, "field_id", plan->before.field_id);
			json.Number(capture, "dimension", plan->before.dimension);
			for (auto &field : {"id", "category", "payload"}) {
				json.Number(business, field, table.GetFieldId(vector<string> {field}).GetFieldIndex().index);
			}
			json.Add(capture, "business_fields", business);
			json.Add(capture, "files", inventory);
			json.Add(capture, "visible", json.Array());
			vector<DuckLakeVortexIndexFile> inputs;
			for (auto &file : plan->selected_files) {
				if (std::find(plan->replaced.begin(), plan->replaced.end(), file.id) == plan->replaced.end()) {
					inputs.push_back(file);
				}
			}
			if (!prune) {
				inputs.push_back({plan->new_file_id, plan->new_path, "", plan->new_rows});
			}
			idx_t remaining = MAX_ARTIFACTS;
			for (auto &file : inputs) {
				const bool output = !prune && file.id == plan->new_file_id;
				auto bytes = Read(fs, output ? plan->private_path : file.uri, remaining, false);
				remaining -= bytes.size();
				auto version = Hash(bytes);
				if (!output && version != file.version) {
					throw InvalidInputException("Vortex rewrite retained source identity changed");
				}
				auto item = json.Object();
				json.Number(item, "id", file.id);
				json.Text(item, "uri", file.uri);
				json.Text(item, "version", version);
				json.Number(item, "row_count", file.row_count);
				yyjson_mut_arr_append(inventory, item);
				view.sources.push_back({file.id, std::move(bytes)});
			}
			view.admission_json = json.Finish(admission);
			auto compose_candidate = [&](DuckLakeVortexIndex replacement, const string &publication) {
				replacement.root = root;
				vector<DuckLakeVortexIndexSegment> segments;
				for (auto &segment : plan->before.segments) {
					if (segment.generation != selected) {
						segments.push_back(segment);
					}
				}
				segments.push_back({root, replacement.generation, replacement.reference, replacement.files});
				Compose(replacement, std::move(segments), plan->table_uuid, publication);
				replacement.name = name;
				replacement.revision = expected_revision + 1;
				plan->candidate = std::move(replacement);
			};
			if (prune) {
				BuildNative(context, view, reference_path, generation, plan->workspace, check_native_paths);
				auto replacement = ParseReference(Read(fs, reference_path, MAX_MANIFEST, true), plan->table_uuid,
				                                  plan->before.field_id);
				if (replacement.generation != generation || replacement.dimension != plan->before.dimension ||
				    replacement.files.size() != inputs.size()) {
					throw InvalidInputException("Vortex prune candidate identity changed");
				}
				replacement.ValidateCoverage(inputs);
				compose_candidate(std::move(replacement), plan->build_id);
			} else {
				build = make_uniq<NativeBuildInput>(context, view, reference_path, generation, plan->workspace,
				                                    check_native_paths);
				prepared.reset(ducklake_vortex_prepare(&build->input));
				build->Check(ducklake_vortex_prepare_error(prepared.get()));
				auto provisional_id = plan->new_file_id;
				plan->bind = [&, provisional_id, compose_candidate](idx_t final_id) {
					DuckLakeVortexBindInput input {prepared.get(), provisional_id, final_id,
					                               DuckLakeVortexControl::Check, &build->control};
					std::unique_ptr<char, decltype(&ducklake_vortex_build_error_free)> error(
					    ducklake_vortex_bind(&input), ducklake_vortex_build_error_free);
					build->Check(error.get());
					compose_candidate(ParseReference(Read(fs, reference_path, MAX_MANIFEST, true), plan->table_uuid,
					                                 plan->before.field_id),
					                  "");
				};
			}
		}
		plan->check("rewrite_candidate_ready");
		if (!prune) {
			CheckBuildDirectoryAccess(context, plan->workspace);
			CheckBuildDirectoryAccess(context, plan->source_root);
			auto fd = openat(work_fd->fd, "rewrite.vortex", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
			if (fd < 0) {
				throw IOException("Cannot open private Vortex rewrite source");
			}
			Descriptor private_file(fd);
			struct stat info;
			if (fstat(fd, &info) || !S_ISREG(info.st_mode) || info.st_size < 0 ||
			    idx_t(info.st_size) != plan->new_bytes || fsync(fd)) {
				throw IOException("Cannot validate and sync private Vortex rewrite source");
			}
			// Make the private link durable before publishing the managed link.
			SyncDirectory(work_fd->fd);
			CheckInterrupted(source, context);
			CheckBuildDirectoryAccess(context, plan->workspace);
			CheckBuildDirectoryAccess(context, plan->source_root);
			if (linkat(work_fd->fd, "rewrite.vortex", source_fd->fd, source_name.c_str(), 0)) {
				if (errno == EEXIST) {
					throw IOException("Vortex rewrite destination already exists; existing file retained");
				}
				throw IOException("Cannot link Vortex rewrite output; roots must share a filesystem");
			}
			SyncDirectory(source_fd->fd);
			plan->check("rewrite_source_linked");
		}
		source.Commit();
		committed = true;
		plan->check("rewrite_after_commit");
		return plan->candidate;
#else
		throw NotImplementedException("Native Vortex rewrite requires POSIX paths");
#endif
	} catch (const std::exception &error) {
		if (committed) {
			throw IOException("Vortex rewrite committed but acknowledgement failed; inspect catalog before retry");
		}
		try {
			Rollback(source);
			Rollback(owner);
			if (registered) {
				ReconcileBuild(owner, catalog_name, plan->build_id, &identity);
			}
		} catch (const std::exception &cleanup) {
			ErrorData failure(error);
			throw Exception(failure.ExtraInfo(), failure.Type(),
			                failure.RawMessage() +
			                    "\nVortex rewrite ownership reconciliation also failed. Inspect "
			                    "rewrite status: " +
			                    ErrorData(cleanup).RawMessage());
		}
		throw;
	}
}

DuckLakeVortexIndex DuckLakeVortexIndex::Publish(
    Connection &owner, const string &catalog_name, const string &schema, const string &table_name, const string &name,
    const string &reference_path, idx_t expected_revision, ClientContext &caller,
    const std::function<void(const string &)> &observe, DuckLakeVortexIndexOperation operation,
    const vector<string> &merge_generations, optional_ptr<const DuckLakeVortexCatalogIdentity> expected_catalog) {
	if (owner.context->transaction.HasActiveTransaction()) {
		throw InvalidInputException("Vortex index publication requires an idle dedicated connection");
	}
	CheckInterrupted(owner, caller);
	auto publication = PublicationLock().GetExclusiveLock([&] { CheckInterrupted(owner, caller); });
	bool attempted = false;
	bool committed = false;
	try {
		CheckInterrupted(owner, caller);
		Name(name);
		if (operation != DuckLakeVortexIndexOperation::MERGE && !merge_generations.empty()) {
			throw InvalidInputException("Only a Vortex merge can select generations");
		}
		auto &transaction = Begin(owner, catalog_name, expected_catalog);
		Initialized(transaction);
		auto &catalog = transaction.GetCatalog();
		auto entry = catalog.GetEntry(*owner.context, CatalogType::TABLE_ENTRY, schema, table_name,
		                              OnEntryNotFound::THROW_EXCEPTION);
		auto &table = entry->Cast<DuckLakeTableEntry>();
		auto &field = table.GetFieldId(vector<string> {"embedding"});
		if (field.Type() != LogicalType::LIST(LogicalType::FLOAT)) {
			throw InvalidInputException("Vortex index field requires FLOAT[]");
		}
		auto &fs = FileSystem::GetFileSystem(*owner.context);
		Canonical(reference_path);
		auto candidate = ParseReference(Read(fs, reference_path, MAX_MANIFEST, true), table.GetTableUUID(),
		                                field.GetFieldIndex().index);
		candidate.root = Canonical(
		    reference_path.substr(0, reference_path.find_last_of('/') == 0 ? 1 : reference_path.find_last_of('/')));
		auto data_path = ResolveLocalPath(fs.ExpandPath(catalog.DataPath()));
		OutsideManagedDataPath(candidate.root, data_path);
		auto where = " WHERE table_uuid=" + Value(table.GetTableUUID()).ToSQLString() +
		             " AND index_name=" + Value(name).ToSQLString();
		auto existing =
		    Query(transaction, "SELECT revision FROM {METADATA_CATALOG}.ducklake_vortex_indexes_v1" + where);
		auto previous = existing->Fetch();
		idx_t revision = previous && previous->size() ? previous->GetValue(0, 0).GetValue<idx_t>() : 0;
		if (revision != expected_revision || revision >= idx_t(NumericLimits<int64_t>::Maximum())) {
			throw TransactionException("Vortex index publication revision conflict");
		}
		vector<DuckLakeVortexIndexSegment> segments;
		if (operation != DuckLakeVortexIndexOperation::REPLACE) {
			if (!revision) {
				throw InvalidInputException("Segment append requires a published index");
			}
			auto previous_index = Lookup(transaction, table, name);
			if (previous_index.dimension != candidate.dimension || previous_index.field_id != candidate.field_id) {
				throw InvalidInputException("Vortex segment vector specification mismatch");
			}
			if (operation == DuckLakeVortexIndexOperation::MERGE) {
				auto selected = previous_index.SelectedFiles(merge_generations);
				if (selected.size() != candidate.files.size()) {
					throw InvalidInputException("Vortex merge must cover exactly the selected segments");
				}
				candidate.ValidateCoverage(selected);
				for (auto &segment : previous_index.segments) {
					if (std::find(merge_generations.begin(), merge_generations.end(), segment.generation) ==
					    merge_generations.end()) {
						segments.push_back(std::move(segment));
					}
				}
			} else {
				segments = std::move(previous_index.segments);
			}
		}
		segments.push_back({candidate.root, candidate.generation, candidate.reference, candidate.files});
		Compose(candidate, std::move(segments), table.GetTableUUID());
		idx_t artifact_budget = MAX_ARTIFACTS;
		for (auto &segment : candidate.segments) {
			auto part = ParseReference(segment.reference, table.GetTableUUID(), field.GetFieldIndex().index);
			part.root = segment.root;
			CheckInterrupted(owner, caller);
			auto generation_path = LocalChild(part.root, part.generation);
			CheckCollectibleDirectory(generation_path, data_path);
			CheckBuildOwnership(transaction, part.root, part.generation, {generation_path});
			auto before = artifact_budget;
			auto manifest = VerifyGeneration(fs, part, data_path, artifact_budget);
			RegisterGeneration(transaction, part, manifest, before - artifact_budget);
		}
		CheckInterrupted(owner, caller);
		if (observe) {
			observe("before_publish_source_admission");
		}
		auto source_guard =
		    DuckLakeVortexReadView::AdmissionLock().GetSharedLock([&] { CheckInterrupted(owner, caller); });
		CheckInterrupted(owner, caller);
		auto current = transaction.GetMetadataManager().GetExtendedFilesForTable(table, transaction.GetSnapshot());
		vector<DuckLakeVortexIndexFile> files;
		idx_t remaining = MAX_ARTIFACTS;
		for (auto &indexed : candidate.files) {
			CheckInterrupted(owner, caller);
			auto found = std::find_if(current.begin(), current.end(), [&](const DuckLakeFileListExtendedEntry &file) {
				return file.file_id.index == indexed.id;
			});
			if (found == current.end() || found->file.path != indexed.uri || found->row_count != indexed.row_count ||
			    found->file.data_format != DataFileFormat::VORTEX || !found->file.encryption_key.empty()) {
				throw InvalidInputException("Referenced Vortex index file is absent or its identity changed");
			}
			auto bytes = Read(fs, indexed.uri, remaining, false);
			remaining -= bytes.size();
			files.push_back({indexed.id, indexed.uri, Hash(bytes), indexed.row_count});
		}
		CheckInterrupted(owner, caller);
		candidate.ValidateCoverage(files);
		candidate.name = name;
		candidate.revision = revision + 1;
		UpdateGenerationRefs(transaction, table.GetTableUUID(), candidate);
		if (observe) {
			observe("after_validation");
		}
		CheckInterrupted(owner, caller);
		if (!revision) {
			Query(transaction, "INSERT INTO {METADATA_CATALOG}.ducklake_vortex_indexes_v1 VALUES(" +
			                       Value(table.GetTableUUID()).ToSQLString() + "," + Value(name).ToSQLString() + ",1," +
			                       Value(candidate.root).ToSQLString() + "," +
			                       Value(candidate.reference).ToSQLString() + ")");
		} else {
			Query(transaction,
			      "UPDATE {METADATA_CATALOG}.ducklake_vortex_indexes_v1 SET revision=" + to_string(candidate.revision) +
			          ",index_root=" + Value(candidate.root).ToSQLString() + ",reference=" +
			          Value(candidate.reference).ToSQLString() + where + " AND revision=" + to_string(revision));
		}
		if (observe) {
			observe("before_commit");
		}
		CheckInterrupted(owner, caller);
		attempted = true;
		owner.Commit();
		committed = true;
		if (observe) {
			observe("after_commit");
		}
		return candidate;
	} catch (...) {
		Rollback(owner);
		if (committed) {
			throw IOException("Vortex index publication committed but acknowledgement failed; inspect catalog before "
			                  "retry; generations retained");
		}
		if (attempted) {
			throw IOException("Vortex index publication commit outcome is uncertain; inspect catalog before retry; "
			                  "generations retained");
		}
		throw;
	}
}
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
namespace {
using vortex_dynamic::DIMENSION;
using vortex_dynamic::MAX_MUTATIONS;
using vortex_dynamic::MAX_VIDS;
using vortex_dynamic::NativeIndex;
constexpr idx_t MAX_MUTATION_BYTES = 4 * 1024 * 1024;
constexpr idx_t MAX_DYNAMIC_GENERATIONS = 16;

using DynamicHead = DuckLakeVortexDynamicHead;

using DynamicAddress = std::pair<idx_t, idx_t>;
struct DynamicRow {
	string row;
	idx_t vid;
};
using DynamicRows = std::map<DynamicAddress, DynamicRow>;
using DynamicFiles = std::map<idx_t, DuckLakeVortexIndexFile>;

string DynamicFields(DuckLakeTableEntry &table) {
	ViewJSON json;
	auto result = json.Array();
	for (auto name : {"id", "embedding", "category", "payload"}) {
		auto &field = DuckLakeVortexReadView::ResolveField(table, name);
		yyjson_mut_arr_append(result, yyjson_mut_uint(json.doc.get(), field.GetFieldIndex().index));
	}
	return json.Finish(result);
}

std::function<void(const string &)> DynamicCheck(ClientContext &context) {
	return [&](const string &stage) {
		CheckInterrupted(context);
		auto state = context.registered_state->Get<DuckLakeVortexDynamicObserver>(DuckLakeVortexDynamicObserver::KEY);
		if (state && state->observe) {
			state->observe(stage);
		}
		CheckInterrupted(context);
	};
}

DuckLakeVortexCatalogIdentity DynamicCatalog(ClientContext &context, const string &catalog, bool write,
                                             optional_ptr<const DuckLakeVortexCatalogIdentity> expected = nullptr) {
	if (!context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Dynamic Vortex operations require autocommit");
	}
	return DuckLakeVortexIndex::ResolveCatalog(context, catalog, write, "Dynamic Vortex", expected);
}

// The optimizer can re-probe a newer head after another publisher wins its CAS.
struct DynamicTaskSuperseded {};

DuckLakeTableEntry &DynamicTable(Connection &owner, DuckLakeTransaction &transaction, const string &schema,
                                 const string &name) {
	return transaction.GetCatalog()
	    .GetEntry(*owner.context, CatalogType::TABLE_ENTRY, schema, name, OnEntryNotFound::THROW_EXCEPTION)
	    ->Cast<DuckLakeTableEntry>();
}

DynamicHead DynamicLookup(DuckLakeTransaction &transaction, DuckLakeTableEntry &table) {
	DynamicHead head;
	head.uuid = table.GetTableUUID();
	auto query = DuckLakeVortexIndex::Query(
	    transaction,
	    "SELECT h.revision,h.index_root,h.generation,h.previous_cursor,h.applied_cursor,h.covered_snapshot,"
	    "h.field_ids,h.builds,h.adds,h.deletes,g.reference,g.manifest,g.artifact_bytes,g.state "
	    "FROM {METADATA_CATALOG}." +
	        string(DYNAMIC_HEADS) + " h LEFT JOIN {METADATA_CATALOG}." + GENERATION_REFS +
	        " r ON h.table_uuid COLLATE C=r.table_uuid AND r.index_name='' "
	        "AND h.index_root COLLATE C=r.index_root AND h.generation COLLATE C=r.generation "
	        "LEFT JOIN {METADATA_CATALOG}." +
	        GENERATIONS +
	        " g ON r.index_root COLLATE C=g.index_root AND r.generation COLLATE C=g.generation "
	        "WHERE h.table_uuid COLLATE C=" +
	        Value(head.uuid).ToSQLString());
	auto row = query->Fetch();
	if (!row || !row->size()) {
		return head;
	}
	if (row->size() != 1 || row->GetValue(13, 0).IsNull() || StringValue::Get(row->GetValue(13, 0)) != "active") {
		throw InvalidInputException("Dynamic Vortex head references an invalid generation");
	}
	head.revision = row->GetValue(0, 0).GetValue<idx_t>();
	head.root = StringValue::Get(row->GetValue(1, 0));
	head.generation = StringValue::Get(row->GetValue(2, 0));
	head.from = row->GetValue(3, 0).GetValue<idx_t>();
	head.cursor = row->GetValue(4, 0).GetValue<idx_t>();
	head.covered = row->GetValue(5, 0).GetValue<idx_t>();
	head.fields = StringValue::Get(row->GetValue(6, 0));
	head.builds = row->GetValue(7, 0).GetValue<idx_t>();
	head.adds = row->GetValue(8, 0).GetValue<idx_t>();
	head.deletes = row->GetValue(9, 0).GetValue<idx_t>();
	head.reference = StringValue::Get(row->GetValue(10, 0));
	head.manifest = StringValue::Get(row->GetValue(11, 0));
	head.bytes = row->GetValue(12, 0).GetValue<idx_t>();
	if (head.covered != head.cursor || head.cursor <= head.from || head.fields != DynamicFields(table)) {
		throw InvalidInputException("Dynamic Vortex head watermark or field binding mismatch");
	}
	return head;
}

vector<Value> DynamicStatus(const DynamicHead &head) {
	return {Value(head.generation),      Value::UBIGINT(head.revision), Value::UBIGINT(head.from),
	        Value::UBIGINT(head.cursor), Value::UBIGINT(head.covered),  Value::UBIGINT(head.builds),
	        Value::UBIGINT(head.adds),   Value::UBIGINT(head.deletes)};
}

DynamicFiles ReadDynamicFiles(yyjson_val *files) {
	Array(files);
	DynamicFiles result;
	idx_t rows = 0;
	auto files_iter = yyjson_arr_iter_with(files);
	while (auto entry = yyjson_arr_iter_next(&files_iter)) {
		Object(entry, 4);
		DuckLakeVortexIndexFile file {Number(entry, "id"), Text(entry, "uri"), Text(entry, "version"),
		                              Number(entry, "row_count")};
		if (file.row_count > MAX_VIDS - rows || !result.emplace(file.id, file).second) {
			throw InvalidInputException("Invalid dynamic Vortex source inventory");
		}
		rows += file.row_count;
	}
	return result;
}

void CheckAddress(const DynamicFiles &files, const DynamicAddress &address) {
	auto file = files.find(address.first);
	if (file == files.end() || address.second >= file->second.row_count) {
		throw InvalidInputException("Dynamic Vortex RowRef lies outside its captured file");
	}
}

std::vector<float> DynamicVector(yyjson_val *vector) {
	Array(vector);
	if (yyjson_arr_size(vector) != DIMENSION) {
		throw InvalidInputException("Dynamic Vortex requires FLOAT[8] vectors");
	}
	std::vector<float> result;
	for (idx_t i = 0; i < DIMENSION; ++i) {
		auto component = yyjson_arr_get(vector, i);
		auto value = float(yyjson_get_num(component));
		if (!yyjson_is_num(component) || !std::isfinite(value)) {
			throw InvalidInputException("Dynamic Vortex requires finite Float32 components");
		}
		result.push_back(value);
	}
	return result;
}

vector<Value> DynamicBusiness(yyjson_val *row, const std::vector<float> &components) {
	Object(row, 4);
	auto id = Member(row, "id");
	Value key;
	if (yyjson_is_sint(id)) {
		key = Value::BIGINT(yyjson_get_sint(id));
	} else if (yyjson_is_uint(id) && yyjson_get_uint(id) <= idx_t(NumericLimits<int64_t>::Maximum())) {
		key = Value::BIGINT(int64_t(yyjson_get_uint(id)));
	} else {
		throw InvalidInputException("Dynamic Vortex requires a non-NULL BIGINT id");
	}
	vector<Value> embedding;
	for (auto value : components) {
		embedding.push_back(Value::FLOAT(value));
	}
	vector<Value> result {key, Value::LIST(LogicalType::FLOAT, std::move(embedding))};
	for (auto name : {"category", "payload"}) {
		auto value = Member(row, name);
		result.push_back(yyjson_is_null(value) ? Value(LogicalType::VARCHAR) : Value(Text(value)));
	}
	return result;
}

struct DynamicSeal {
	idx_t total = 0, schema_version = 0;
	idx_t uncovered_inline_rows = 0;
	DynamicFiles files;
	DynamicRows rows;
};

DynamicSeal DecodeDynamicSeal(const DynamicHead &head) {
	CheckGenerationReference(head.reference, head.generation);
	Plan(head.reference, head.manifest, head.bytes);
	Parsed json(head.manifest);
	auto seal = json.Root();
	auto inline_rows = yyjson_obj_get(seal, "uncovered_inline_rows");
	Object(seal, inline_rows ? 12 : 11);
	if (Number(seal, "format_version") != 1 || Text(seal, "backend") != DYNAMIC_BACKEND ||
	    Text(seal, "generation") != head.generation || Text(seal, "table_uuid") != head.uuid ||
	    Text(seal, "field_ids") != head.fields || Number(seal, "snapshot_id") != head.covered) {
		throw InvalidInputException("Dynamic Vortex checkpoint seal or binding mismatch");
	}
	DynamicSeal result;
	result.total = Number(seal, "next_vid");
	result.schema_version = Number(seal, "schema_version");
	result.uncovered_inline_rows = inline_rows ? Number(inline_rows) : 0;
	result.files = ReadDynamicFiles(Member(seal, "files"));
	auto rows = Member(seal, "rows");
	Array(rows);
	if (result.total > MAX_VIDS || yyjson_arr_size(rows) > result.total) {
		throw InvalidInputException("Dynamic Vortex VID budget exceeded");
	}
	if (inline_rows && (!result.uncovered_inline_rows || result.uncovered_inline_rows > MAX_VIDS - yyjson_arr_size(rows))) {
		throw InvalidInputException("Invalid dynamic Vortex inline coverage");
	}
	set<idx_t> vids;
	auto rows_iter = yyjson_arr_iter_with(rows);
	while (auto entry = yyjson_arr_iter_next(&rows_iter)) {
		Object(entry, 4);
		DynamicAddress address {Number(entry, "file_id"), Number(entry, "row_offset")};
		CheckAddress(result.files, address);
		auto vid = Number(entry, "vid");
		if (vid >= result.total || !vids.insert(vid).second ||
		    !result.rows.emplace(address, DynamicRow {JSON(Member(entry, "row")), vid}).second) {
			throw InvalidInputException("Duplicate or invalid dynamic Vortex VID or RowRef");
		}
	}
	return result;
}

string ReadDynamicArtifact(int32_t root, const string &path, idx_t limit, bool sync) {
	auto parent = OpenParent(root, path, false);
	auto fd = openat(parent.directory->fd, parent.name.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
	if (fd < 0) {
		throw IOException("Cannot open dynamic Vortex artifact: %s", path);
	}
	Descriptor owned(fd);
	struct stat info;
	if (fstat(fd, &info) || !S_ISREG(info.st_mode) || info.st_uid != getuid() || info.st_nlink != 1 ||
	    info.st_size < 0 || idx_t(info.st_size) > limit) {
		throw InvalidInputException("Invalid or over-budget dynamic Vortex artifact: %s", path);
	}
	string bytes(idx_t(info.st_size), '\0');
	for (idx_t offset = 0; offset < bytes.size();) {
		auto count = pread(fd, &bytes[offset], bytes.size() - offset, offset);
		if (count < 0 && errno == EINTR) {
			continue;
		}
		if (count <= 0) {
			throw IOException("Cannot read dynamic Vortex artifact: %s", path);
		}
		offset += idx_t(count);
	}
	if (sync && fsync(fd)) {
		throw IOException("Cannot sync dynamic Vortex artifact: %s", path);
	}
	return bytes;
}

void MakeDynamicDirectory(int32_t fd, const string &name) {
	if (mkdirat(fd, name.c_str(), 0700)) {
		throw IOException("Cannot create exclusive dynamic Vortex directory: %s", name);
	}
}

void WriteDynamicFile(int32_t root, const string &path, const string &bytes, bool sync) {
	auto parent = OpenParent(root, path, false);
	auto fd =
	    openat(parent.directory->fd, parent.name.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
	if (fd < 0) {
		throw IOException("Cannot create dynamic Vortex file: %s", path);
	}
	Descriptor owned(fd);
	for (idx_t offset = 0; offset < bytes.size();) {
		auto count = write(fd, bytes.data() + offset, bytes.size() - offset);
		if (count < 0 && errno == EINTR) {
			continue;
		}
		if (count <= 0) {
			throw IOException("Cannot write dynamic Vortex file: %s", path);
		}
		offset += idx_t(count);
	}
	if (sync && fsync(fd)) {
		throw IOException("Cannot sync dynamic Vortex file: %s", path);
	}
}

void CopyDynamicCheckpoint(ClientContext &context, const DynamicHead &head, int32_t into,
                           const std::function<void(const string &)> &check) {
	CheckGenerationReference(head.reference, head.generation);
	auto plan = Plan(head.reference, head.manifest, head.bytes);
	CheckBuildDirectoryAccess(context, LocalChild(head.root, head.generation));
	auto directory = OpenRoot(head.root, false);
	auto generation = OpenDirectory(directory->fd, head.generation, false);
	InspectDirectory(generation->fd, "", plan);
	for (auto &path : plan.directories) {
		auto parent = OpenParent(into, path, false);
		MakeDynamicDirectory(parent.directory->fd, parent.name);
	}
	for (const auto &file : plan.files) {
		check("dynamic_copy_artifact");
		auto bytes = ReadDynamicArtifact(generation->fd, file.path, file.size, false);
		if (bytes.size() != file.size || Hash(bytes) != file.checksum) {
			throw InvalidInputException("Dynamic Vortex artifact verification failed: %s", file.path);
		}
		if (file.path != "manifest.json") {
			WriteDynamicFile(into, file.path, bytes, false);
		}
	}
}

void SealDynamicCheckpoint(DynamicHead &head, const DynamicSeal &sealed, int32_t workspace,
                           const std::function<void(const string &)> &check) {
	auto artifacts = OpenDirectory(workspace, "artifacts", false);
	CollectionPlan inventory;
	InspectBuild(artifacts->fd, "artifacts", inventory, check);
	if (inventory.files.empty()) {
		throw InvalidInputException("Dynamic Vortex checkpoint has no artifacts");
	}
	ViewJSON json;
	auto seal = json.Object();
	json.Number(seal, "format_version", 1);
	json.Text(seal, "backend", DYNAMIC_BACKEND);
	json.Text(seal, "generation", head.generation);
	json.Text(seal, "table_uuid", head.uuid);
	json.Text(seal, "field_ids", head.fields);
	json.Number(seal, "snapshot_id", head.covered);
	json.Number(seal, "schema_version", sealed.schema_version);
	json.Number(seal, "next_vid", sealed.total);
	if (sealed.uncovered_inline_rows) {
		json.Number(seal, "uncovered_inline_rows", sealed.uncovered_inline_rows);
	}
	auto files = json.Array();
	json.Add(seal, "files", files);
	for (auto &item : sealed.files) {
		auto file = json.Object();
		json.Number(file, "id", item.first);
		json.Text(file, "uri", item.second.uri);
		json.Text(file, "version", item.second.version);
		json.Number(file, "row_count", item.second.row_count);
		yyjson_mut_arr_append(files, file);
	}
	auto rows = json.Array();
	json.Add(seal, "rows", rows);
	idx_t row_bytes = 0;
	for (auto &item : sealed.rows) {
		auto &entry = item.second;
		if (entry.row.size() > MAX_MANIFEST - row_bytes) {
			throw InvalidInputException("Dynamic Vortex checkpoint row mapping exceeds the manifest budget");
		}
		row_bytes += entry.row.size();
		auto row = json.Object();
		json.Number(row, "file_id", item.first.first);
		json.Number(row, "row_offset", item.first.second);
		json.Number(row, "vid", entry.vid);
		Parsed parsed(entry.row);
		json.Add(row, "row", yyjson_val_mut_copy(json.doc.get(), parsed.Root()));
		yyjson_mut_arr_append(rows, row);
	}
	auto declared = json.Array();
	json.Add(seal, "artifacts", declared);
	std::sort(inventory.files.begin(), inventory.files.end(),
	          [](const CollectedFile &left, const CollectedFile &right) { return left.path < right.path; });
	for (auto &file : inventory.files) {
		if (file.size > MAX_ARTIFACTS - head.bytes) {
			throw InvalidInputException("Dynamic Vortex checkpoint exceeds the artifact budget");
		}
		auto bytes = ReadDynamicArtifact(workspace, file.path, file.size, true);
		if (bytes.size() != file.size) {
			throw InvalidInputException("Dynamic Vortex checkpoint changed during sealing");
		}
		head.bytes += file.size;
		auto entry = json.Object();
		json.Text(entry, "path", file.path.substr(strlen("artifacts/")));
		json.Number(entry, "size", file.size);
		json.Text(entry, "checksum", Hash(bytes));
		yyjson_mut_arr_append(declared, entry);
	}
	head.manifest = json.Finish(seal);
	if (head.manifest.size() > MAX_MANIFEST) {
		throw InvalidInputException("Dynamic Vortex checkpoint exceeds the manifest budget");
	}
	ViewJSON ref;
	auto reference = ref.Object();
	ref.Number(reference, "format_version", 1);
	ref.Text(reference, "backend", DYNAMIC_BACKEND);
	auto gen = ref.Object();
	ref.Add(reference, "generation", gen);
	ref.Text(gen, "generation", head.generation);
	auto manifest = ref.Object();
	ref.Add(gen, "manifest", manifest);
	ref.Text(manifest, "path", "manifest.json");
	ref.Number(manifest, "size", head.manifest.size());
	ref.Text(manifest, "checksum", Hash(head.manifest));
	head.reference = ref.Finish(reference);
	auto plan = Plan(head.reference, head.manifest, head.bytes);
	WriteDynamicFile(workspace, "manifest.json", head.manifest, true);
	InspectDirectory(workspace, "", plan);
	for (auto dir = plan.directories.rbegin(); dir != plan.directories.rend(); ++dir) {
		auto parent = OpenParent(workspace, *dir, false);
		auto owned = OpenDirectory(parent.directory->fd, parent.name, false);
		SyncDirectory(owned->fd);
	}
	SyncDirectory(workspace);
}

DynamicSeal CaptureDynamic(DuckLakeVortexReadView &view, const DynamicHead &head, bool materialized_only) {
	if ((!materialized_only && view.inline_rows) || view.snapshot_id != head.covered ||
	    (head.revision == 1 && !view.visible_rows) ||
	    view.visible_rows > MAX_VIDS) {
		throw InvalidInputException("Dynamic Vortex requires the requested committed, flushed ReadView");
	}
	Parsed admission(view.admission_json);
	auto capture = Member(Member(admission.Root(), "capture"), "file_capture");
	auto business = Member(capture, "business_fields");
	ViewJSON fields;
	auto ids = fields.Array();
	for (auto value : {Number(business, "id"), Number(capture, "field_id"), Number(business, "category"),
	                   Number(business, "payload")}) {
		yyjson_mut_arr_append(ids, yyjson_mut_uint(fields.doc.get(), value));
	}
	if (Text(capture, "table_uuid") != head.uuid || fields.Finish(ids) != head.fields) {
		throw TransactionException("Dynamic Vortex captured table or field identity changed");
	}
	DynamicSeal result;
	result.schema_version = Number(capture, "schema_version");
	result.uncovered_inline_rows = view.inline_rows;
	result.files = ReadDynamicFiles(Member(capture, "files"));
	Parsed rows(view.rows_json);
	auto rows_iter = yyjson_arr_iter_with(rows.Root());
	while (auto entry = yyjson_arr_iter_next(&rows_iter)) {
		auto ref = Member(entry, "row_ref");
		const auto kind = Text(ref, "kind");
		if (materialized_only && kind == "inline") {
			continue;
		}
		if (kind != "file") {
			throw InvalidInputException("Dynamic Vortex requires physical file RowRefs");
		}
		DynamicAddress address {Number(ref, "file_id"), Number(ref, "row_offset")};
		CheckAddress(result.files, address);
		if (!result.rows.emplace(address, DynamicRow {JSON(Member(entry, "row")), 0}).second) {
			throw InvalidInputException("Duplicate dynamic Vortex RowRef");
		}
	}
	if (result.rows.size() != view.visible_rows - view.inline_rows) {
		throw InvalidInputException("Dynamic Vortex captured RowRef count changed");
	}
	return result;
}

void ApplyDynamic(ClientContext &context, const DynamicHead &previous, DynamicHead &next, DynamicSeal &snapshot,
                  int32_t workspace, const string &path, const std::function<void(const string &)> &check,
                  DuckLakeVortexDynamicMode mode) {
	const bool incremental = previous.revision && mode != DuckLakeVortexDynamicMode::RESEED;
	const bool serial_lire = mode == DuckLakeVortexDynamicMode::SERIAL_LIRE;
	std::unique_ptr<NativeIndex> native;
	std::vector<float> adds;
	std::vector<uint32_t> deletes;
	idx_t mutation_bytes = 0;
	idx_t added_rows = 0;
	DynamicSeal old;
	if (previous.revision) {
		old = DecodeDynamicSeal(previous);
		for (auto &item : snapshot.files) {
			auto before = old.files.find(item.first);
			auto &file = item.second;
			if (before != old.files.end() &&
			    (before->second.version != file.version || before->second.uri != file.uri ||
			     before->second.row_count != file.row_count)) {
				throw InvalidInputException("Dynamic Vortex source file identity changed");
			}
		}
		for (auto &item : old.rows) {
			if (!snapshot.rows.count(item.first)) {
				deletes.push_back(uint32_t(item.second.vid));
			}
		}
		if (incremental) {
			snapshot.total = old.total;
		}
	}
	for (auto &item : snapshot.rows) {
		auto before = old.rows.find(item.first);
		auto &row = item.second;
		const bool retained = before != old.rows.end();
		if (retained && row.row != before->second.row) {
			throw InvalidInputException("Dynamic Vortex physical row values changed");
		}
		if (incremental && retained) {
			row.vid = before->second.vid;
			continue;
		}
		if (snapshot.total >= MAX_VIDS) {
			throw InvalidInputException("Dynamic Vortex VID budget exceeded");
		}
		row.vid = snapshot.total++;
		// Reseeding resets native IDs while applying the same budget to the source delta.
		if (previous.revision && !retained) {
			const auto bytes = row.row.size() + 3 * sizeof(uint64_t);
			if (added_rows + deletes.size() >= MAX_MUTATIONS || bytes > MAX_MUTATION_BYTES - mutation_bytes) {
				throw InvalidInputException("Dynamic Vortex mutation budget exceeded");
			}
			added_rows++;
			mutation_bytes += bytes;
		}
		Parsed parsed(row.row);
		auto vector = DynamicVector(Member(parsed.Root(), "embedding"));
		DynamicBusiness(parsed.Root(), vector);
		adds.insert(adds.end(), vector.begin(), vector.end());
	}
	if (deletes.size() > MAX_MUTATIONS || mutation_bytes + deletes.size() * sizeof(uint32_t) > MAX_MUTATION_BYTES) {
		throw InvalidInputException("Dynamic Vortex mutation budget exceeded");
	}
	if (!incremental) {
		MakeDynamicDirectory(workspace, "artifacts");
		native = NativeIndex::Seed(path, adds, [&] { check("dynamic_after_first_posting_writer"); });
		next.builds = 1;
		check("dynamic_native_build");
	} else {
		CopyDynamicCheckpoint(context, previous, workspace, check);
		native = NativeIndex::Open(path, false);
		if (native->Total() != old.total || native->Live() != old.rows.size()) {
			throw InvalidInputException("Dynamic Vortex base VID inventory mismatch");
		}
		if (!deletes.empty()) {
			native->Delete(deletes, serial_lire && adds.empty(), check);
			next.deletes = deletes.size();
		}
		if (!adds.empty()) {
			check("dynamic_before_add");
			next.adds = serial_lire ? native->Add(adds, check) : native->Add(adds);
		}
		check("dynamic_native_mutated");
	}
	if (native->Total() != snapshot.total || native->Live() != snapshot.rows.size()) {
		throw InvalidInputException("Dynamic Vortex final VID inventory mismatch");
	}
	native->Checkpoint(path);
	native.reset();
	SealDynamicCheckpoint(next, snapshot, workspace, check);
	check("dynamic_verify_checkpoint");
	native = NativeIndex::Open(path, true);
	if (native->Total() != snapshot.total || native->Live() != snapshot.rows.size()) {
		throw InvalidInputException("Reopened dynamic Vortex checkpoint has a different VID inventory");
	}
	// With matching cardinality, checking each mapped VID also verifies the unmapped VIDs are tombstones.
	for (auto &item : snapshot.rows) {
		if (native->Deleted(uint32_t(item.second.vid))) {
			throw InvalidInputException("Reopened dynamic Vortex checkpoint deleted a visible VID");
		}
	}
	native->VerifyPostingCoverage();
}

struct DynamicScratch {
	const std::function<void(const string &)> &check;
	const std::function<void(const string &)> &action;
	std::exception_ptr failure;

	static uint8_t Invoke(DynamicScratch &state, const std::function<void(const string &)> &function,
	                      const uint8_t *ptr, uint64_t size) {
		try {
			function(string(reinterpret_cast<const char *>(ptr), size));
			return 0;
		} catch (...) {
			state.failure = std::current_exception();
			return 1;
		}
	}
	static uint8_t Check(void *context, const uint8_t *ptr, uint64_t size) {
		auto &state = *static_cast<DynamicScratch *>(context);
		return Invoke(state, state.check, ptr, size);
	}
	static uint8_t Run(void *context, const uint8_t *ptr, uint64_t size) {
		auto &state = *static_cast<DynamicScratch *>(context);
		return Invoke(state, state.action, ptr, size);
	}
};

void WithDynamicIndex(ClientContext &context, const DynamicHead &head, const DynamicSeal &seal,
                      const string &managed, unique_ptr<DuckLakeVortexCollectionLock::Key> &collection,
                      const std::function<void(const string &)> &check,
                      const std::function<void(NativeIndex &)> &search) {
	CheckCollectibleDirectory(head.root, managed);
	auto temporary = getenv("TMPDIR");
	auto parent = ResolveLocalPath(temporary && *temporary ? temporary : "/tmp");
	CheckBuildDirectoryAccess(context, parent);
	std::function<void(const string &)> action = [&](const string &path) {
		CheckBuildDirectoryAccess(context, path);
		auto directory = OpenRoot(path, false);
		CopyDynamicCheckpoint(context, head, directory->fd, check);
		auto index = NativeIndex::Open(LocalChild(path, "artifacts"), true);
		if (index->Total() != seal.total || index->Live() != seal.rows.size()) {
			throw InvalidInputException("Dynamic Vortex checkpoint and ReadView VID inventory differ");
		}
		collection.reset();
		check("dynamic_after_open");
		search(*index);
		check("dynamic_after_ann");
	};
	DynamicScratch scratch {check, action, nullptr};
	DuckLakeVortexScratchInput input {reinterpret_cast<const uint8_t *>(managed.data()),
	                                  managed.size(),
	                                  reinterpret_cast<const uint8_t *>(parent.data()),
	                                  parent.size(),
	                                  0,
	                                  0,
	                                  DynamicScratch::Check,
	                                  &scratch};
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> result(
	    ducklake_vortex_with_query_scratch(&input, DynamicScratch::Run), ducklake_vortex_query_free);
	if (scratch.failure) {
		std::rethrow_exception(scratch.failure);
	}
	if (!result) {
		throw InternalException("Dynamic Vortex scratch returned no result");
	}
	if (auto error = ducklake_vortex_query_error(result.get())) {
		throw IOException("%s", error);
	}
}

} // namespace

DuckLakeVortexDynamicHead DuckLakeVortexDynamic::BindQuery(DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
                                                          idx_t snapshot, uint32_t dimension,
                                                          const string &index_name) {
	if (dimension != DIMENSION) {
		throw InvalidInputException("Dynamic Vortex query requires the managed FLOAT[8] index");
	}
	DuckLakeVortexWriteBatch::RequireManagedTable(transaction, table, dimension, index_name);
	auto head = DynamicLookup(transaction, table);
	if (!head.revision || head.covered > snapshot) {
		throw InvalidInputException("Dynamic Vortex requires a published generation at or before the query snapshot");
	}
	return head;
}

DuckLakeVortexDynamicCoverage DuckLakeVortexDynamic::OptimizerCoverage(DuckLakeTransaction &transaction,
                                                                      DuckLakeTableEntry &table,
                                                                      const string &index_name, const string &root) {
	auto head = BindQuery(transaction, table, transaction.GetSnapshot().snapshot_id, DIMENSION, index_name);
	if (head.root != root || head.manifest.size() > MAX_MANIFEST) {
		throw InvalidInputException("Dynamic Vortex optimizer requires the published private index root and manifest");
	}
	Parsed manifest(head.manifest);
	auto rows = Member(manifest.Root(), "rows");
	Array(rows);
	DuckLakeVortexDynamicCoverage coverage {head.revision, head.covered, yyjson_arr_size(rows), {}};
	for (const auto &file : ReadDynamicFiles(Member(manifest.Root(), "files"))) {
		coverage.files.insert(file.first);
	}
	return coverage;
}

bool DuckLakeVortexDynamic::ShouldAdvanceBeforeFlush(Connection &reader, DuckLakeTransaction &transaction,
                                                     DuckLakeTableEntry &table, const string &index_name,
                                                     idx_t inline_rows, const std::function<void()> &check) {
	const auto snapshot = transaction.GetSnapshot();
	auto head = BindQuery(transaction, table, snapshot.snapshot_id, DIMENSION, index_name);
	auto seal = DecodeDynamicSeal(head);
	unordered_map<string, idx_t> covered_paths;
	for (const auto &file : transaction.GetMetadataManager().GetExtendedFilesForTable(table, snapshot)) {
		if (seal.files.count(file.file_id.index)) {
			covered_paths.emplace(file.file.path, file.file_id.index);
		}
	}
	auto name = KeywordHelper::WriteOptionallyQuoted(transaction.GetCatalog().GetName()) + "." +
	            KeywordHelper::WriteOptionallyQuoted(table.schema.name) + "." +
	            KeywordHelper::WriteOptionallyQuoted(table.name);
	auto rows = reader.SendQuery("SELECT filename,file_row_number FROM " + name + " AT (VERSION => " +
	                             to_string(snapshot.snapshot_id) + ") WHERE NOT starts_with(filename,'ducklake_inlined_data_')");
	if (rows->HasError()) {
		rows->ThrowError();
	}
	idx_t materialized_rows = 0, retained_rows = 0;
	while (auto chunk = rows->Fetch()) {
		check();
		materialized_rows += chunk->size();
		if (materialized_rows > MAX_VIDS) {
			throw InvalidInputException("Dynamic Vortex flush plan exceeds the visible row budget");
		}
		for (idx_t i = 0; i < chunk->size(); ++i) {
			auto path = covered_paths.find(chunk->GetValue(0, i).GetValue<string>());
			if (path != covered_paths.end() && seal.rows.count({path->second, chunk->GetValue(1, i).GetValue<idx_t>()})) {
				++retained_rows;
			}
		}
	}
	if (rows->HasError()) {
		rows->ThrowError();
	}
	// Only visible T rows are additions after flush. Existing physical RowRefs in both
	// snapshots do not consume the mutation budget.
	const auto mutations = materialized_rows + seal.rows.size() - 2 * retained_rows;
	return mutations && mutations <= MAX_MUTATIONS && mutations + inline_rows > MAX_MUTATIONS;
}

DuckLakeVortexDynamicCandidates DuckLakeVortexDynamic::SearchReadView(
    ClientContext &context, DuckLakeVortexReadView &view, const DuckLakeVortexSearchRequest &request,
    const std::function<void(const string &)> &observe) {
	if (!view.dynamic_head || !view.generation_guard || request.query.size() != DIMENSION) {
		throw InvalidInputException("Dynamic Vortex query requires a bound FLOAT[8] ReadView");
	}
	using Clock = std::chrono::steady_clock;
	const auto micros = [](Clock::duration duration) {
		return idx_t(std::chrono::duration_cast<std::chrono::microseconds>(duration).count());
	};
	const auto started = Clock::now();
	auto dynamic_check = DynamicCheck(context);
	std::function<void(const string &)> check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		dynamic_check(stage);
	};
	const auto &head = *view.dynamic_head;
	const auto seal = DecodeDynamicSeal(head);
	Parsed admission(view.admission_json);
	auto capture = Member(Member(admission.Root(), "capture"), "file_capture");
	auto files = ReadDynamicFiles(Member(capture, "files"));
	for (const auto &file : files) {
		auto covered = seal.files.find(file.first);
		if (covered != seal.files.end() &&
		    (covered->second.uri != file.second.uri || covered->second.version != file.second.version ||
		     covered->second.row_count != file.second.row_count)) {
			throw InvalidInputException("Dynamic Vortex covered source file identity changed");
		}
	}
	DuckLakeVortexDynamicCandidates result;
	std::vector<uint8_t> allowed((seal.total + 7) / 8);
	vector<DynamicRows::const_iterator> by_vid(seal.total, seal.rows.end());
	auto visible = Member(capture, "visible");
	Array(visible);
	bool has_eligible_rows = false;
	auto visible_iter = yyjson_arr_iter_with(visible);
	while (auto row = yyjson_arr_iter_next(&visible_iter)) {
		check("dynamic_visibility");
		DynamicAddress address {Number(row, "file_id"), Number(row, "row_offset")};
		auto covered = seal.rows.find(address);
		if (covered == seal.rows.end()) {
			continue;
		}
		result.covered.push_back({address.first, address.second});
		if (request.filter_category) {
			Parsed business(covered->second.row);
			auto category = Member(business.Root(), "category");
			if (yyjson_is_null(category) || Text(category) != request.category) {
				continue;
			}
		}
		auto vid = covered->second.vid;
		by_vid[vid] = covered;
		allowed[vid / 8] |= uint8_t(1) << (vid % 8);
		has_eligible_rows = true;
	}
	auto managed = ResolveLocalPath(view.managed_data_path);
	const auto before_open = Clock::now();
	result.filter_us = micros(before_open - started);
	WithDynamicIndex(context, head, seal, managed, view.generation_guard, check, [&](NativeIndex &index) {
		const auto opened = Clock::now();
		result.index_open_us = micros(opened - before_open);
		if (!has_eligible_rows) {
			return;
		}
		check("dynamic_before_ann");
		auto hits = index.Search(std::vector<float>(request.query.begin(), request.query.end()), uint32_t(request.k),
		                         allowed);
		result.searched = true;
		for (const auto &hit : hits) {
			if (hit.vid >= by_vid.size() || by_vid[hit.vid] == seal.rows.end()) {
				throw InvalidInputException("Dynamic Vortex ANN returned an invisible or duplicate VID");
			}
			const auto &address = by_vid[hit.vid]->first;
			result.hits.push_back({address.first, address.second});
			by_vid[hit.vid] = seal.rows.end();
		}
		result.ann_us = micros(Clock::now() - opened);
	});
	return result;
}

void DuckLakeVortexDynamic::Initialize(ClientContext &context, const string &catalog) {
	auto binding = DynamicCatalog(context, catalog, true);
	auto guard = DuckLakeVortexIndex::PublicationLock().GetExclusiveLock([&] { CheckInterrupted(context); });
	Connection owner(*context.db);
	try {
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, &binding);
		DuckLakeVortexIndex::Initialized(transaction);
		DuckLakeVortexIndex::Query(
		    transaction,
		    "CREATE TABLE {METADATA_CATALOG}." + string(DYNAMIC_HEADS) +
		        "(table_uuid VARCHAR PRIMARY KEY,revision UBIGINT NOT NULL CHECK(revision>0),"
		        "index_root VARCHAR NOT NULL,generation VARCHAR NOT NULL,previous_cursor UBIGINT NOT NULL,"
		        "applied_cursor UBIGINT NOT NULL,covered_snapshot UBIGINT NOT NULL,field_ids VARCHAR NOT NULL,"
		        "builds UBIGINT NOT NULL,adds UBIGINT NOT NULL,deletes UBIGINT NOT NULL,"
		        "CHECK(applied_cursor=covered_snapshot AND previous_cursor<applied_cursor))");
		CheckInterrupted(context);
		owner.Commit();
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		throw;
	}
}

vector<Value> DuckLakeVortexDynamic::Advance(ClientContext &context, const string &catalog, const string &schema,
                                             const string &table_name, const string &root, const string &uuid,
                                             idx_t expected_revision, idx_t expected_snapshot,
                                             optional_ptr<const DuckLakeVortexDynamicTask> task,
                                             DuckLakeVortexDynamicMode mode) {
	if (!expected_snapshot || expected_revision >= idx_t(NumericLimits<int64_t>::Maximum()) || root.empty() ||
	    root[0] != '/' || root.size() > 65536 || root.find('\0') != string::npos) {
		throw InvalidInputException("Invalid dynamic Vortex root, revision or snapshot");
	}
	if (mode != DuckLakeVortexDynamicMode::ADVANCE && (!expected_revision || task)) {
		throw InvalidInputException(mode == DuckLakeVortexDynamicMode::SERIAL_LIRE
		                                ? "Serial LIRE requires an explicit advance of an existing dynamic Vortex index"
		                                : "Reseeding requires an existing dynamic Vortex index and an explicit request");
	}
	auto binding = DynamicCatalog(context, catalog, true, task ? &task->identity : nullptr);
	auto observe = DynamicCheck(context);
	std::function<void(const string &)> check = [&](const string &stage) {
		observe(stage);
		if (task && task->observe) {
			task->observe(stage);
		}
		CheckBuildDirectoryAccess(context, root);
	};
	auto interrupt = [&] {
		CheckInterrupted(context);
	};
	auto collection = DuckLakeVortexIndex::CollectionLock().GetSharedLock(interrupt);
	Connection owner(*context.db);
	auto claim = task ? task->run_id : UUID::ToString(UUID::GenerateRandomUUID());
	auto work_name = ".build-" + claim;
	auto workspace_path = LocalChild(root, work_name);
	DynamicHead next;
	next.uuid = uuid;
	next.root = root;
	next.generation = "generation-" + claim;
	next.revision = expected_revision + 1;
	next.cursor = next.covered = expected_snapshot;
	bool registered = false, commit_attempted = false, committed = false;
	try {
		DynamicHead previous;
		unique_ptr<Descriptor> directory;
		{
			auto publish = DuckLakeVortexIndex::PublicationLock().GetExclusiveLock(interrupt);
			auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, &binding);
			DuckLakeVortexIndex::Initialized(transaction);
			auto &table = DynamicTable(owner, transaction, schema, table_name);
			const auto snapshot = transaction.GetSnapshot().snapshot_id;
			if (table.GetTableUUID() != uuid ||
			    (task ? snapshot < expected_snapshot : snapshot != expected_snapshot)) {
				throw TransactionException("Dynamic Vortex requested table or committed snapshot changed");
			}
			DuckLakeVortexWriteBatch::RequireManagedTable(transaction, table, DIMENSION,
			                                              task ? task->index_name : string());
			next.fields = DynamicFields(table);
			previous = DynamicLookup(transaction, table);
			if (task && previous.revision && (previous.revision != expected_revision || previous.covered >= expected_snapshot)) {
				throw DynamicTaskSuperseded {};
			}
			if (previous.revision != expected_revision || previous.covered >= expected_snapshot ||
			    (previous.revision && previous.root != root) || (task && !previous.revision)) {
				throw TransactionException("Dynamic Vortex publication revision, cursor or root conflict");
			}
			auto occupancy = DuckLakeVortexIndex::Query(
			    transaction,
			    "SELECT count(*) FROM (SELECT index_root,generation FROM {METADATA_CATALOG}." + string(BUILDS) +
			        " WHERE index_name='' AND NOT keep_generation UNION SELECT index_root,generation "
			        "FROM {METADATA_CATALOG}." +
			        GENERATIONS +
			        " WHERE starts_with(reference,'{\"format_version\":1,\"backend\":\"spfresh.dynamic\",'))");
			// Initial publication leaves room for a replacement candidate alongside the active head.
			const auto limit = previous.revision ? MAX_DYNAMIC_GENERATIONS : MAX_DYNAMIC_GENERATIONS - 1;
			if (occupancy->Fetch()->GetValue(0, 0).GetValue<idx_t>() >= limit) {
				throw InvalidInputException("Dynamic Vortex candidate and generation budget exceeded");
			}
			next.from = previous.cursor;
			auto &fs = FileSystem::GetFileSystem(context);
			auto managed = ResolveLocalPath(fs.ExpandPath(transaction.GetCatalog().DataPath()));
			Canonical(root);
			CheckBuildDirectoryAccess(context, root);
			CheckCollectibleDirectory(root, managed);
			directory = OpenRoot(root, false);
			struct stat info;
			if (fstat(directory->fd, &info) || info.st_uid != getuid() || (info.st_mode & 0777) != 0700) {
				throw InvalidInputException("Dynamic Vortex requires a private index root");
			}
			auto generation_path = LocalChild(root, next.generation);
			CheckBuildOwnership(transaction, root, next.generation, {workspace_path, generation_path});
			if (fs.DirectoryExists(workspace_path) || fs.FileExists(workspace_path) ||
			    fs.DirectoryExists(generation_path) || fs.FileExists(generation_path)) {
				throw InvalidInputException("Dynamic Vortex candidate path already exists");
			}
			DuckLakeVortexIndex::Query(transaction, "INSERT INTO {METADATA_CATALOG}." + string(BUILDS) + " VALUES(" +
			                                            Value(claim).ToSQLString() + "," + Value(uuid).ToSQLString() +
			                                            ",''," + to_string(expected_revision) + "," +
			                                            Value(root).ToSQLString() + "," +
			                                            Value(next.generation).ToSQLString() + "," +
			                                            Value(workspace_path).ToSQLString() + ",'','allocated',false)");
			interrupt();
			owner.Commit();
			registered = true;
		}
		check("dynamic_registered");
		MakeDynamicDirectory(directory->fd, work_name);
		SyncDirectory(directory->fd);
		auto workspace = OpenDirectory(directory->fd, work_name, false);
		BuildState(owner, catalog, claim, "building", &binding);
		DuckLakeVortexViewOptions options {catalog, schema, table_name, DIMENSION, MAX_ARTIFACTS, MAX_VIDS, ""};
		options.expected_table_uuid = uuid;
		if (task) {
			options.pinned_snapshot = expected_snapshot;
		}
		auto view = DuckLakeVortexReadView::Acquire(task ? task->source : owner, options, check, &context, &binding);
		auto snapshot = CaptureDynamic(view, next, bool(task));
		view = DuckLakeVortexReadView();
		ApplyDynamic(context, previous, next, snapshot, workspace->fd, LocalChild(workspace_path, "artifacts"), check,
		             mode);
		CheckBuildDirectoryAccess(context, root);
		auto current_root = OpenRoot(root, false);
		struct stat saved, current;
		if (fstat(directory->fd, &saved) || fstat(current_root->fd, &current) || saved.st_dev != current.st_dev ||
		    saved.st_ino != current.st_ino ||
		    renameat2(directory->fd, work_name.c_str(), directory->fd, next.generation.c_str(), RENAME_NOREPLACE)) {
			throw IOException("Cannot seal dynamic Vortex candidate without replacing an existing path");
		}
		SyncDirectory(directory->fd);
		BuildState(owner, catalog, claim, "sealed", &binding);
		check("dynamic_sealed");

		auto publish = DuckLakeVortexIndex::PublicationLock().GetExclusiveLock(interrupt);
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, &binding);
		auto &table = DynamicTable(owner, transaction, schema, table_name);
		auto current_head = DynamicLookup(transaction, table);
		const auto current_snapshot = transaction.GetSnapshot().snapshot_id;
		if (table.GetTableUUID() != uuid ||
		    (task ? current_snapshot < expected_snapshot : current_snapshot != expected_snapshot) ||
		    DynamicFields(table) != next.fields) {
			throw TransactionException("Dynamic Vortex publication lost its table, ReadView or revision");
		}
		if (current_head.revision != expected_revision ||
		    current_head.generation != previous.generation || current_head.cursor != next.from) {
			if (task && current_head.revision) {
				throw DynamicTaskSuperseded {};
			}
			throw TransactionException("Dynamic Vortex publication lost its table, ReadView or revision");
		}
		DuckLakeVortexIndex generation {};
		// The empty reference name is reserved here because named static indexes require a nonempty name.
		generation.root = root;
		generation.generation = next.generation;
		generation.reference = next.reference;
		generation.segments.push_back({root, next.generation, next.reference, {}});
		RegisterGeneration(transaction, generation, next.manifest, next.bytes);
		UpdateGenerationRefs(transaction, uuid, generation);
		auto status = DynamicStatus(next);
		if (previous.revision) {
			auto updated = DuckLakeVortexIndex::Query(
			    transaction,
			    "UPDATE {METADATA_CATALOG}." + string(DYNAMIC_HEADS) + " SET revision=" + status[1].ToSQLString() +
			        ",generation=" + status[0].ToSQLString() + ",previous_cursor=" + status[2].ToSQLString() +
			        ",applied_cursor=" + status[3].ToSQLString() + ",covered_snapshot=" + status[4].ToSQLString() +
			        ",builds=" + status[5].ToSQLString() + ",adds=" + status[6].ToSQLString() +
			        ",deletes=" + status[7].ToSQLString() + " WHERE table_uuid COLLATE C=" + Value(uuid).ToSQLString() +
			        " AND revision=" + to_string(expected_revision) + " RETURNING revision");
			if (!updated->Fetch()) {
				throw TransactionException("Dynamic Vortex publication ownership changed");
			}
		} else {
			DuckLakeVortexIndex::Query(
			    transaction,
			    "INSERT INTO {METADATA_CATALOG}." + string(DYNAMIC_HEADS) + " VALUES(" + Value(uuid).ToSQLString() +
			        "," + status[1].ToSQLString() + "," + Value(root).ToSQLString() + "," + status[0].ToSQLString() +
			        "," + status[2].ToSQLString() + "," + status[3].ToSQLString() + "," + status[4].ToSQLString() +
			        "," + Value(next.fields).ToSQLString() + "," + status[5].ToSQLString() + "," +
			        status[6].ToSQLString() + "," + status[7].ToSQLString() + ")");
		}
		// The sealed generation takes ownership after the workspace has been renamed.
		auto completed = DuckLakeVortexIndex::Query(
		    transaction, "DELETE FROM {METADATA_CATALOG}." + string(BUILDS) +
		                     " WHERE build_id=" + Value(claim).ToSQLString() +
		                     " AND state='published' AND keep_generation RETURNING build_id");
		if (!completed->Fetch()) {
			throw TransactionException("Dynamic Vortex build ownership changed");
		}
		if (task) {
			DuckLakeVortexOptimizer::RecordDynamicPublication(transaction, uuid, task->index_name, task->run_id,
			                                                  next.generation, next.revision);
		}
		check("dynamic_before_commit");
		commit_attempted = true;
		owner.Commit();
		committed = true;
		check("dynamic_after_commit");
		return status;
	} catch (const DynamicTaskSuperseded &) {
		DuckLakeVortexIndex::Rollback(owner);
		if (registered) {
			ReconcileBuild(owner, catalog, claim, &binding);
		}
		return {};
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		if (commit_attempted) {
			throw IOException(committed ? "Dynamic Vortex committed before acknowledgement; inspect SQL status"
			                            : "Dynamic Vortex commit outcome unknown; inspect SQL status");
		}
		if (registered) {
			ReconcileBuild(owner, catalog, claim, &binding);
		}
		throw;
	}
}

vector<Value> DuckLakeVortexDynamic::Status(ClientContext &context, const string &catalog, const string &schema,
                                            const string &table) {
	auto binding = DynamicCatalog(context, catalog, false);
	Connection owner(*context.db);
	try {
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, &binding);
		auto head = DynamicLookup(transaction, DynamicTable(owner, transaction, schema, table));
		owner.Commit();
		if (!head.revision) {
			throw InvalidInputException("No published dynamic Vortex generation");
		}
		return DynamicStatus(head);
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		throw;
	}
}

vector<vector<Value>> DuckLakeVortexDynamic::Search(ClientContext &context, const string &catalog, const string &schema,
                                                    const string &table, idx_t expected_snapshot,
                                                    const vector<float> &query, idx_t k) {
	if (!expected_snapshot || k < 1 || k > 64 || query.size() != DIMENSION ||
	    !std::all_of(query.begin(), query.end(), [](float v) { return std::isfinite(v); })) {
		throw InvalidInputException("Invalid dynamic Vortex snapshot, FLOAT[8] query or k");
	}
	auto binding = DynamicCatalog(context, catalog, false);
	auto check = DynamicCheck(context);
	auto collection = DuckLakeVortexIndex::CollectionLock().GetSharedLock([&] { CheckInterrupted(context); });
	Connection owner(*context.db);
	DynamicHead head;
	string managed;
	try {
		auto &transaction = DuckLakeVortexIndex::Begin(owner, catalog, &binding);
		head = DynamicLookup(transaction, DynamicTable(owner, transaction, schema, table));
		managed = ResolveLocalPath(FileSystem::GetFileSystem(context).ExpandPath(transaction.GetCatalog().DataPath()));
		owner.Commit();
	} catch (...) {
		DuckLakeVortexIndex::Rollback(owner);
		throw;
	}
	if (!head.revision || head.covered != expected_snapshot) {
		throw InvalidInputException("Dynamic Vortex coverage watermark mismatch");
	}
	auto seal = DecodeDynamicSeal(head);
	if (seal.uncovered_inline_rows) {
		throw InvalidInputException("Dynamic Vortex direct search requires a fully materialized checkpoint");
	}
	map<idx_t, DynamicRows::const_iterator> rows;
	for (auto item = seal.rows.cbegin(); item != seal.rows.cend(); ++item) {
		rows.emplace(item->second.vid, item);
	}
	vector<vector<Value>> output;
	WithDynamicIndex(context, head, seal, managed, collection, check, [&](NativeIndex &index) {
		auto hits = index.Search(std::vector<float>(query.begin(), query.end()), uint32_t(k));
		if (hits.size() != MinValue<idx_t>(k, rows.size())) {
			throw InvalidInputException("Dynamic Vortex returned an incomplete ANN result");
		}
		set<idx_t> seen;
		for (auto &hit : hits) {
			auto found = rows.find(hit.vid);
			if (found == rows.end() || !seen.insert(hit.vid).second) {
				throw InvalidInputException("Dynamic Vortex returned a duplicate or invisible VID");
			}
			auto &item = *found->second;
			Parsed parsed(item.second.row);
			auto embedding = DynamicVector(Member(parsed.Root(), "embedding"));
			auto values = DynamicBusiness(parsed.Root(), embedding);
			values.push_back(Value::FLOAT(hit.distance));
			values.push_back(Value::UBIGINT(item.first.first));
			values.push_back(Value::UBIGINT(item.first.second));
			values.push_back(Value(head.generation));
			values.push_back(Value::UBIGINT(head.cursor));
			values.push_back(Value::UBIGINT(head.covered));
			output.push_back(std::move(values));
		}
	});
	return output;
}
#endif

} // namespace duckdb
