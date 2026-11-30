/// What keeps the metadata in a SQLite file safe: the guarded database factory and the
/// inspection of a file before `idb_sqflite` sees it. Native only (`dart:io`).
library;

export 'src/sqlite/guarded_open.dart'
    show
        MetadataOpenEvent,
        MetadataOpenEventKind,
        OpenedMetadata,
        metadataFormat,
        openSqliteMetadataStore;
export 'src/sqlite/guarded_database_factory.dart'
    show DatabaseDowngradeRefused, GuardedDatabaseFactory;
export 'src/sqlite/snapshot_file.dart' show MetadataSnapshotter, snapshotFormat;
export 'src/repair_lock_io.dart' show FileRepairLock;
export 'src/sqlite/sqlite_file_inspection.dart'
    show
        SqliteFileInspection,
        SqliteFileState,
        idbSqfliteSignature,
        inspectSqliteFile,
        knownIdbSqfliteInternalVersion;
