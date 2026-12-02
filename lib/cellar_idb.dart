/// The metadata database for cellar: one record per stored object in an IndexedDB
/// database, through `idb_shim` (the browser's IndexedDB, or SQLite on the VM and on
/// devices), with the bytes in a `DataStore`.
library;

export 'src/checksum.dart' show Checksum, crc32MetadataKey;
export 'src/composed_backend.dart'
    show ComposedBackend, LegacySidecarsFound, StagedBytesLost;
export 'src/idb_file_metadata_store.dart'
    show IdbFileMetadataStore, md5MetadataKey;
export 'src/journal.dart'
    show JournalEntry, JournaledMetadataStore, OwedOperation, RepairState;
export 'src/repair_lock.dart'
    show InProcessRepairLock, RepairLock, defaultRepairLock;
export 'src/snapshot_lookup.dart' show SnapshotLookup, SnapshotRecord;
