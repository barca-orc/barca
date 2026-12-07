/* Linux-only exit observer for isolated benchmark commands. No product code is linked. */
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <unistd.h>

__attribute__((destructor)) static void report_resources(void) {
    if (!getenv("BARCA_AUDIT_RESOURCES")) return;
    struct rusage usage;
    if (getrusage(RUSAGE_SELF, &usage)) return;
    long peak = -1;
    char line[256];
    FILE *status = fopen("/proc/self/status", "r");
    if (status) {
        while (fgets(line, sizeof line, status)) {
            if (sscanf(line, "VmHWM: %ld kB", &peak) == 1) break;
        }
        fclose(status);
    }
    double cpu = (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000.0
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000.0;
    fprintf(stderr, "[audit-resources] pid=%ld peak_kib=%ld cpu_ms=%.3f\n",
            (long)getpid(), peak, cpu);
}
