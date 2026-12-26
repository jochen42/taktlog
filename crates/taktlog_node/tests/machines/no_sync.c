/* A sync that does nothing. With this library, the test must find lost rows. */
int fsync(int file) { (void)file; return 0; }
int fdatasync(int file) { (void)file; return 0; }
int sync_file_range(int f, long o, long n, unsigned int g) { (void)f; (void)o; (void)n; (void)g; return 0; }
