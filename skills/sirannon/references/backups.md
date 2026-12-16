# Backups

Call `db.backupCapabilities()` first. The browser, Bun, and Expo drivers report `fullCopy: false`, which means that `db.backup` throws `BACKUP_UNSUPPORTED` on them.

## Copies to a file

- `await db.backup(path)` copies the open database while the app keeps writing to it. It throws `BACKUP_ERROR` when a file already exists at the path, so give each copy a new name.
- `db.scheduleBackup({ cron, destDir, maxFiles, onBackup, onError })` repeats the copy on the cron schedule and keeps the newest `maxFiles` files, 5 by default. Upload the file in `onBackup`, which Sirannon awaits before it deletes older copies.
- The schedule keeps no process alive, so a script that only schedules a backup exits before the first copy.

## Continuous backups and a restore to a moment

1. Write a `BackupDestination` with `listPieces`, `readPiece`, and `writePiece` for the user's storage.
2. Open the database with `{ backups: { destination } }`. Sirannon then takes a full copy, after which it captures the write-ahead log every 60 seconds by default.
3. Read `db.backupStatus()` to confirm that a backup cycle has finished.
4. Restore with `restoreBackup({ destination, driver, destPath, moment })` from `@delali/sirannon-db/backup`, into a path where no file exists yet.

Read `backup-destinations.md` and `backup-restore.md` in the versioned documentation before you write the destination.
