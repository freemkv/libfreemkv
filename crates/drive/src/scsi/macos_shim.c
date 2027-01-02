#include <IOKit/IOKitLib.h>
#include <IOKit/IOCFPlugIn.h>
#include <IOKit/storage/IOMedia.h>
#include <IOKit/scsi/SCSITaskLib.h>
#include <CoreFoundation/CoreFoundation.h>
#include <DiskArbitration/DiskArbitration.h>
#include <dispatch/dispatch.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <spawn.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <inttypes.h>
#include <stdio.h>
#include <errno.h>
#include <stdarg.h>
#include <mach/mach_error.h>
#include <libproc.h>
#include <sys/xattr.h>
#include <sys/param.h>
#include <sys/mount.h>

extern void freemkv_macos_diagnostic(const char *message);

static void diagnostic(const char *format, ...) {
    char message[2048];
    va_list args;
    va_start(args, format);
    vsnprintf(message, sizeof(message), format, args);
    va_end(args);
    freemkv_macos_diagnostic(message);
}

static void diagnostic_launch(void) {
    char path[PROC_PIDPATHINFO_MAXSIZE] = {0};
    int length = proc_pidpath(getpid(), path, sizeof(path));
    diagnostic("executable=%s path_result=%d", path, length);
    if (length > 0) {
        const char *attributes[] = { "com.apple.quarantine", "com.apple.provenance" };
        for (unsigned i = 0; i < sizeof(attributes) / sizeof(attributes[0]); i++) {
            errno = 0;
            ssize_t size = getxattr(path, attributes[i], NULL, 0, 0, 0);
            int error = errno;
            diagnostic("executable attribute=%s size=%lld errno=%d state=%s", attributes[i],
                (long long)size, error, size >= 0 ? "present" : error == ENOATTR ? "absent" : "unavailable");
        }
    }
    memset(path, 0, sizeof(path));
    length = proc_pidpath(getppid(), path, sizeof(path));
    diagnostic("parent_pid=%d executable=%s path_result=%d", getppid(), path, length);
}

static void diagnostic_result(const char *stage, IOReturn result) {
    diagnostic("stage=%s result=0x%08x description=%s", stage,
        (unsigned)result, mach_error_string(result));
}

static void diagnostic_service(io_service_t service) {
    io_name_t name = {0}, cls = {0};
    io_string_t path = {0};
    uint64_t registry_id = 0;
    IORegistryEntryGetName(service, name);
    IOObjectGetClass(service, cls);
    IORegistryEntryGetPath(service, kIOServicePlane, path);
    IORegistryEntryGetRegistryEntryID(service, &registry_id);
    diagnostic("selected registry_id=%" PRIu64 " name=%s class=%s path=%s",
        registry_id, name, cls, path);
    CFTypeRef types = IORegistryEntryCreateCFProperty(service,
        CFSTR("IOCFPlugInTypes"), kCFAllocatorDefault, 0);
    CFStringRef description = types ? CFCopyDescription(types) : NULL;
    char text[1024] = {0};
    if (description) CFStringGetCString(description, text, sizeof(text), kCFStringEncodingUTF8);
    diagnostic("IOCFPlugInTypes=%s", types ? text : "missing");
    if (description) CFRelease(description);
    if (types) CFRelease(types);
}

extern char **environ;

// ── Cancellation (stop design §2.9 M2) ─────────────────────────────────────

// shim_open_exclusive's result when the caller's cancel byte is set; Rust maps it to Halted.
#define SHIM_CANCELLED (-6)
// The longest a shim wait sleeps between cancel-byte checks (§2.9: "sliced at ≤ 20 ms").
#define SHIM_WAIT_SLICE_MS 20
// diskutil unmount budget; a wedged unmount is killed so open() still returns (§2.9).
#define SHIM_DISKUTIL_BUDGET_MS 20000
// Wait between ObtainExclusiveAccess retries (the unmount not yet released).
#define SHIM_SETTLE_MS 500
// DiskArbitration claim wait, so a wedged DA can't hang open().
#define SHIM_DA_CLAIM_MS 5000
// The least an unmount is given while a deadline has anything left: a mounted disc needs it.
#define SHIM_UNMOUNT_MIN_MS 3000

void shim_close(void);

// The cancel byte is the Rust Halt's AtomicBool; the Acquire load pairs with its Release (SS-23).
static int shim_cancelled(const volatile uint8_t *cancel) {
    return cancel && __atomic_load_n(cancel, __ATOMIC_ACQUIRE) != 0;
}

static uint64_t shim_now_ns(void) {
    return clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
}

// The next wait until `end_ns`: at most one slice, in nanoseconds.
static uint64_t shim_slice_ns(uint64_t now_ns, uint64_t end_ns) {
    uint64_t left = end_ns - now_ns;
    uint64_t slice = (uint64_t)SHIM_WAIT_SLICE_MS * NSEC_PER_MSEC;
    return left < slice ? left : slice;
}

// What is left until `end_ns`, in ms and at most `most`. 0 as `end_ns`: no deadline.
static uint32_t shim_left_ms(uint64_t end_ns, uint32_t most) {
    if (!end_ns) return most;
    uint64_t now = shim_now_ns();
    uint64_t left = now < end_ns ? (end_ns - now) / NSEC_PER_MSEC : 0;
    return left < most ? (uint32_t)left : most;
}

// Sleep `ms`. 0 once slept out, SHIM_CANCELLED on cancel.
static int sliced_sleep(uint32_t ms, const volatile uint8_t *cancel) {
    uint64_t end = shim_now_ns() + (uint64_t)ms * NSEC_PER_MSEC;
    for (;;) {
        if (shim_cancelled(cancel)) return SHIM_CANCELLED;
        uint64_t now = shim_now_ns();
        if (now >= end) return 0;
        usleep((useconds_t)((shim_slice_ns(now, end) + NSEC_PER_USEC - 1) / NSEC_PER_USEC));
    }
}

// Wait up to `ms` for `sem`. 0 signalled, 1 timed out, SHIM_CANCELLED on cancel.
static int sliced_sem_wait(dispatch_semaphore_t sem, uint32_t ms, const volatile uint8_t *cancel) {
    uint64_t end = shim_now_ns() + (uint64_t)ms * NSEC_PER_MSEC;
    for (;;) {
        if (shim_cancelled(cancel)) return SHIM_CANCELLED;
        uint64_t now = shim_now_ns();
        if (now >= end) return 1;
        int64_t slice = (int64_t)shim_slice_ns(now, end);
        // Apple dispatch/semaphore.h: "Returns zero on success, or non-zero if the timeout occurred."
        if (dispatch_semaphore_wait(sem, dispatch_time(DISPATCH_TIME_NOW, slice)) == 0) {
            return 0;
        }
    }
}

// Run `path argv` (no shell; stdout/stderr to /dev/null) and wait for it, killing it on
// budget or cancel. 0 exited, 1 budget spent, SHIM_CANCELLED, -1 spawn failed.
static int run_and_reap(const char *path, char *const argv[], uint32_t budget_ms,
                        const volatile uint8_t *cancel, pid_t *pid_out) {
    posix_spawn_file_actions_t fa;
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, STDOUT_FILENO, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addopen(&fa, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
    pid_t pid;
    int spawned = posix_spawn(&pid, path, &fa, NULL, argv, environ);
    posix_spawn_file_actions_destroy(&fa);
    if (spawned != 0) return -1;
    if (pid_out) *pid_out = pid;
    uint64_t end = shim_now_ns() + (uint64_t)budget_ms * NSEC_PER_MSEC;
    int status;
    int outcome;
    for (;;) {
        // wait(2): "The WNOHANG option is used to indicate that the call should not block if
        // there are no processes that wish to report status." r < 0 (ECHILD): already gone.
        pid_t r = waitpid(pid, &status, WNOHANG);
        if (r < 0 && errno == EINTR) continue;
        if (r == pid && !(WIFEXITED(status) && WEXITSTATUS(status) == 0)) {
            diagnostic("stage=%s wait_status=0x%x", path, (unsigned)status);
        }
        if (r == pid || r < 0) return 0;
        if (shim_cancelled(cancel)) { outcome = SHIM_CANCELLED; break; }
        uint64_t now = shim_now_ns();
        if (now >= end) { outcome = 1; break; }
        usleep((useconds_t)((shim_slice_ns(now, end) + NSEC_PER_USEC - 1) / NSEC_PER_USEC));
    }
    // signal(3): "Except for the SIGKILL and SIGSTOP signals, the signal() function allows for
    // a signal to be caught" — so the reap converges; still bounded (1 s) and sliced.
    kill(pid, SIGKILL);
    for (int i = 0; i < 1000 / SHIM_WAIT_SLICE_MS; i++) {
        pid_t r = waitpid(pid, &status, WNOHANG);
        if (r == pid || (r < 0 && errno != EINTR)) break;
        usleep(SHIM_WAIT_SLICE_MS * 1000);
    }
    return outcome;
}

// ── Mounts ─────────────────────────────────────────────────────────────────

// Runs `diskutil <verb> <bsd_name>`. What came of it says shim_is_mounted.
void shim_diskutil(const char *verb, const char *bsd_name) {
    char *const argv[] = { "diskutil", (char *)verb, (char *)bsd_name, NULL };
    int result = run_and_reap("/usr/sbin/diskutil", argv, SHIM_DISKUTIL_BUDGET_MS, NULL, NULL);
    diagnostic("stage=diskutil verb=%s result=%d", verb, result);
}

// 1 while the disk `bsd_name` or a part of it is mounted, else 0.
int shim_is_mounted(const char *bsd_name) {
    struct statfs *mounts = NULL;
    int count = getmntinfo_r_np(&mounts, MNT_NOWAIT);
    size_t len = strlen(bsd_name);
    int found = 0;
    for (int i = 0; i < count && !found; i++) {
        const char *from = mounts[i].f_mntfromname;
        if (strncmp(from, "/dev/", 5) != 0 || strncmp(from + 5, bsd_name, len) != 0) continue;
        // `disk4` or `disk4s1`, not `disk40`.
        found = from[5 + len] == 0 || from[5 + len] == 's';
    }
    free(mounts);
    return found;
}

// ── Types ──────────────────────────────────────────────────────────────────

typedef struct {
    IOCFPlugInInterface      **plugin;
    MMCDeviceInterface       **mmc;
    SCSITaskDeviceInterface  **scsi;
    int                        exclusive;
    // DiskArbitration claim held for the whole session so diskarbitrationd
    // cannot remount the disc out from under an in-progress rip (the mount
    // approval callback dissents while claimed).
    DASessionRef               da_session;
    DADiskRef                  da_disk;
    dispatch_queue_t           da_queue;
    int                        da_claimed;
    // Claim whose callback had not arrived by the 5 s timeout; resolved in da_release.
    struct DAClaimResult      *da_pending;
} ShimHandle;

typedef struct {
    char device_selector[32];
    char vendor[32];
    char model[48];
    char firmware[16];
    char bsd_name[32];
} ShimDriveInfo;

// ── Global handle (single-drive, same as before) ──────────────────────────

static ShimHandle g_handle = {NULL, NULL, NULL, 0};

// Serializes read-modify-write of the process-global g_handle fields and the
// g_da_bsd buffer so concurrent/re-entrant open+close can't interleave a check
// with a mutate. NOT held across the bounded 5 s async-claim wait (would serialize).
static pthread_mutex_t g_handle_lock = PTHREAD_MUTEX_INITIALIZER;

// ── Registry helpers ──────────────────────────────────────────────────────

// Convert a registry property to a C string.
//
// The value is taken as CFTypeRef, not CFStringRef, and its type is checked
// before use. IORegistryEntryCreateCFProperty / CFDictionaryGetValue return
// whatever the driver published: the IOKit registry contract (Apple, "Accessing
// Hardware From Applications" — Device Access and the I/O Kit) fixes the
// property KEYS, not the CoreFoundation type behind them, and a third-party
// optical driver publishing a CFNumber or CFData for "BSD Name" or "Product
// Revision Level" is legal. CFStringGetCString on a non-CFString aborts the
// process (CFRuntime type assertion) — from inside the public
// scsi::list_drives(), which is documented never to fail. Wrong type → treated
// as absent.
static int cfstring_to_cstr(CFTypeRef cf, char *buf, size_t buflen) {
    if (!cf) return 0;
    if (CFGetTypeID(cf) != CFStringGetTypeID()) return 0;
    if (!CFStringGetCString((CFStringRef)cf, buf, buflen, kCFStringEncodingUTF8)) return 0;
    return 1;
}

static int registry_entry_bsd_name(io_registry_entry_t entry, char *buf, size_t buflen) {
    CFTypeRef cf = IORegistryEntryCreateCFProperty(entry, CFSTR("BSD Name"),
        kCFAllocatorDefault, 0);
    if (!cf) return 0;
    int ok = cfstring_to_cstr(cf, buf, buflen);
    CFRelease(cf);
    return ok;
}

// Optical services outlive their IOMedia nodes, which disappear for an empty
// tray and during exclusive access. Use the service registry ID as the stable
// selector throughout insertion, ripping and ejection (until unplug/reboot).
static int registry_id_selector(io_registry_entry_t entry, char *buf, size_t buflen) {
    uint64_t registry_id = 0;
    if (IORegistryEntryGetRegistryEntryID(entry, &registry_id) != KERN_SUCCESS) return 0;
    int n = snprintf(buf, buflen, "ioreg:%" PRIu64, registry_id);
    return n > 0 && (size_t)n < buflen;
}

// BD, DVD and CD-only drives publish distinct service and driver classes
// (IOBDServices / IODVDServices / IOCompactDiscServices and the matching
// IO*BlockStorageDriver). All three are optical drives; IOServiceMatching
// matches a class and its subclasses only, so each is queried in turn.
static const char *const k_optical_services[] = {
    "IOBDServices", "IODVDServices", "IOCompactDiscServices", NULL
};
static const char *const k_optical_drivers[] = {
    "IOBDBlockStorageDriver", "IODVDBlockStorageDriver", "IOCDBlockStorageDriver", NULL
};
// DVD and CD discs publish IODVDMedia / IOCDMedia, subclasses of IOMedia.
static const char *const k_media_classes[] = { kIOMediaClass, NULL };

static int conforms_to_any(io_object_t obj, const char *const *classes) {
    for (; *classes; classes++) {
        if (IOObjectConformsTo(obj, *classes)) return 1;
    }
    return 0;
}

// The default IOKit port is MACH_PORT_NULL (kIOMainPortDefault), on every macOS: no
// IOMainPort/IOMasterPort call, so no availability check the Rust link cannot resolve.
static mach_port_t shim_main_port(void) { return MACH_PORT_NULL; }

// Visitor result: 0 = continue (svc released), 1 = stop and return svc
// (retained), 2 = stop (svc released).
typedef int (*optical_visit_fn)(io_service_t svc, void *ctx);

// `failed`, when given, is set if a class could not be listed: services may be missing.
static io_service_t visit_optical_services(mach_port_t mp, optical_visit_fn visit, void *ctx,
                                           int *failed) {
    for (int i = 0; k_optical_services[i]; i++) {
        CFMutableDictionaryRef matching = IOServiceMatching(k_optical_services[i]);
        io_iterator_t iter;
        if (!matching || IOServiceGetMatchingServices(mp, matching, &iter) != KERN_SUCCESS) {
            if (failed) *failed = 1;
            continue;
        }
        io_service_t svc;
        while ((svc = IOIteratorNext(iter)) != 0) {
            // A service matched by an earlier class was already visited.
            int seen = 0;
            for (int j = 0; j < i && !seen; j++) {
                seen = IOObjectConformsTo(svc, k_optical_services[j]);
            }
            int act = seen ? 0 : visit(svc, ctx);
            if (act == 1) {
                io_service_t kept = svc, rest;
                while ((rest = IOIteratorNext(iter)) != 0) IOObjectRelease(rest);
                IOObjectRelease(iter);
                return kept;
            }
            IOObjectRelease(svc);
            if (act == 2) {
                while ((svc = IOIteratorNext(iter)) != 0) IOObjectRelease(svc);
                IOObjectRelease(iter);
                return 0;
            }
        }
        IOObjectRelease(iter);
    }
    return 0;
}

static io_service_t for_each_optical_service(mach_port_t mp, optical_visit_fn visit, void *ctx) {
    return visit_optical_services(mp, visit, ctx, NULL);
}

static int parse_registry_id_selector(const char *selector, uint64_t *registry_id) {
    static const char prefix[] = "ioreg:";
    if (strncmp(selector, prefix, sizeof(prefix) - 1) != 0) return 0;
    const char *digits = selector + sizeof(prefix) - 1;
    if (!*digits) return 0;
    for (const char *p = digits; *p; p++) {
        if (*p < '0' || *p > '9') return 0;
    }
    errno = 0;
    char *end = NULL;
    unsigned long long parsed = strtoull(digits, &end, 10);
    if (errno == ERANGE || !end || *end || end == digits) return 0;
    *registry_id = (uint64_t)parsed;
    return 1;
}

static int visit_registry_id(io_service_t svc, void *ctx) {
    uint64_t candidate = 0;
    return IORegistryEntryGetRegistryEntryID(svc, &candidate) == KERN_SUCCESS
        && candidate == *(const uint64_t *)ctx;
}

static io_service_t find_bdsvc_by_registry_id(mach_port_t mp, uint64_t registry_id) {
    return for_each_optical_service(mp, visit_registry_id, &registry_id);
}

static io_registry_entry_t find_child_of_class(io_registry_entry_t parent, const char *const *classes) {
    io_iterator_t iter;
    kern_return_t kr = IORegistryEntryGetChildIterator(parent, kIOServicePlane, &iter);
    if (kr != KERN_SUCCESS) return 0;

    io_registry_entry_t child;
    while ((child = IOIteratorNext(iter)) != 0) {
        if (conforms_to_any(child, classes)) {
            IOObjectRelease(iter);
            return child;
        }
        IOObjectRelease(child);
    }
    IOObjectRelease(iter);
    return 0;
}

static io_registry_entry_t find_parent_of_class(io_registry_entry_t entry, const char *const *classes) {
    io_registry_entry_t parent;
    kern_return_t kr = IORegistryEntryGetParentEntry(entry, kIOServicePlane, &parent);
    if (kr != KERN_SUCCESS) return 0;

    if (conforms_to_any(parent, classes)) {
        return parent;
    }
    IOObjectRelease(parent);
    return 0;
}

// Given an optical service (BD/DVD/CD), find the BSD name of its IOMedia child.
// Chain: service -> IO*BlockStorageDriver -> IOMedia (has "BSD Name")
static int bdsvc_to_bsd_name(io_registry_entry_t bdsvc, char *buf, size_t buflen) {
    io_registry_entry_t driver = find_child_of_class(bdsvc, k_optical_drivers);
    if (!driver) return 0;

    io_registry_entry_t media = find_child_of_class(driver, k_media_classes);
    IOObjectRelease(driver);
    if (!media) return 0;

    int ok = registry_entry_bsd_name(media, buf, buflen);
    IOObjectRelease(media);
    return ok;
}

// Given an optical service, extract Device Characteristics strings.
static void bdsvc_device_info(io_registry_entry_t bdsvc, ShimDriveInfo *info) {
    // "Device Characteristics" is declared a dictionary, but the value is
    // driver-published and the registry contract does not enforce the type.
    // CFDictionaryGetValue on a non-dictionary aborts the process, so the type
    // is checked before it is used as one. Each member string is type-checked
    // in turn by cfstring_to_cstr.
    CFTypeRef dc = IORegistryEntryCreateCFProperty(bdsvc,
        CFSTR("Device Characteristics"), kCFAllocatorDefault, 0);
    if (!dc) return;
    if (CFGetTypeID(dc) != CFDictionaryGetTypeID()) {
        CFRelease(dc);
        return;
    }
    CFDictionaryRef dict = (CFDictionaryRef)dc;

    CFTypeRef val;

    val = CFDictionaryGetValue(dict, CFSTR("Vendor Name"));
    if (val) cfstring_to_cstr(val, info->vendor, sizeof(info->vendor));

    val = CFDictionaryGetValue(dict, CFSTR("Product Name"));
    if (val) cfstring_to_cstr(val, info->model, sizeof(info->model));

    val = CFDictionaryGetValue(dict, CFSTR("Product Revision Level"));
    if (val) cfstring_to_cstr(val, info->firmware, sizeof(info->firmware));

    CFRelease(dc);
}

static int visit_bsd_name(io_service_t svc, void *ctx) {
    char name[64];
    return bdsvc_to_bsd_name(svc, name, sizeof(name))
        && strcmp(name, (const char *)ctx) == 0;
}

// Find the optical service that owns the given BSD name.
// Returns a retained io_service_t (caller must release), or 0.
static io_service_t find_bdsvc_by_bsd_name(mach_port_t mp, const char *bsd_name) {
    return for_each_optical_service(mp, visit_bsd_name, (void *)bsd_name);
}

// The optical service an IOMedia hangs under (retained), or 0 for any other disk.
static io_service_t optical_service_of_media(io_registry_entry_t media) {
    io_registry_entry_t driver = find_parent_of_class(media, k_optical_drivers);
    if (!driver) return 0;
    io_registry_entry_t bdsvc = find_parent_of_class(driver, k_optical_services);
    IOObjectRelease(driver);
    return bdsvc;
}

// As above, walking up from IOMedia: the fallback for when bdsvc_to_bsd_name fails (e.g. a disc
// under exclusive access). Chain: IOMedia -> IO*BlockStorageDriver -> IO*Services.
static io_service_t find_bdsvc_from_iomedia(mach_port_t mp, const char *bsd_name) {
    CFMutableDictionaryRef matching = IOServiceMatching("IOMedia");
    if (!matching) return 0;

    io_iterator_t iter;
    kern_return_t kr = IOServiceGetMatchingServices(mp, matching, &iter);
    if (kr != KERN_SUCCESS) return 0;

    io_service_t result = 0;
    io_service_t media;
    while ((media = IOIteratorNext(iter)) != 0) {
        char name[64];
        if (registry_entry_bsd_name(media, name, sizeof(name))
            && strcmp(name, bsd_name) == 0)
        {
            result = optical_service_of_media(media);
            if (result) {
                IOObjectRelease(media);
                break;
            }
        }
        IOObjectRelease(media);
    }

    IOObjectRelease(iter);
    return result;
}

// ── DiskArbitration claim ──────────────────────────────────────────────────

// ObtainExclusiveAccess gates SCSI but not diskarbitrationd, which can remount
// the disc mid-rip. We hold a DADiskClaim + mount-approval dissenter for the
// session so nothing remounts our disc until shim_close().

static char g_da_bsd[32];

// Registry ID of the drive this process holds exclusively, 0 for none. Read without the lock.
static uint64_t g_held_id;

// Dissent a remount only for OUR disk; every other disk is approved so we
// never block the rest of the system's volumes.
static DADissenterRef da_mount_approval(DADiskRef disk, void *ctx) {
    (void)ctx;
    const char *n = DADiskGetBSDName(disk);
    pthread_mutex_lock(&g_handle_lock);
    int ours = (n && strcmp(n, g_da_bsd) == 0);
    pthread_mutex_unlock(&g_handle_lock);
    if (!ours) return NULL;
    // Under exclusive access our media node is gone, and its name goes to the next disk attached.
    uint64_t held = __atomic_load_n(&g_held_id, __ATOMIC_ACQUIRE);
    io_service_t media = DADiskCopyIOMedia(disk);
    if (held && media) {
        io_service_t svc = optical_service_of_media(media);
        uint64_t id = 0;
        int known = svc && IORegistryEntryGetRegistryEntryID(svc, &id) == KERN_SUCCESS;
        if (svc) IOObjectRelease(svc);
        if (!svc || (known && id != held)) {
            IOObjectRelease(media);
            return NULL;
        }
    }
    if (media) IOObjectRelease(media);
    return DADissenterCreate(kCFAllocatorDefault, kDAReturnBusy,
        CFSTR("freemkv is reading this disc"));
}

// Refuse an involuntary claim release; we give it back only in shim_close().
static DADissenterRef da_claim_release(DADiskRef disk, void *ctx) {
    (void)disk; (void)ctx;
    return DADissenterCreate(kCFAllocatorDefault, kDAReturnBusy,
        CFSTR("freemkv still holds this disc"));
}

// Heap-allocated and reference-counted (rc=2: one ref for da_hold, one for the
// async callback) so neither the struct nor its semaphore is freed while the
// other side may still touch it. This matters on the 5 s timeout path, where
// da_hold returns but da_claim_done can still fire later — a stack DAClaimResult
// would be a use-after-free, and never releasing the semaphore would leak it.
typedef struct DAClaimResult {
    dispatch_semaphore_t sem; int ok; volatile int done; volatile int rc;
} DAClaimResult;

static void da_claim_result_release(DAClaimResult *r) {
    if (__sync_sub_and_fetch(&r->rc, 1) == 0) {
        dispatch_release(r->sem);
        free(r);
    }
}

static void da_claim_done(DADiskRef disk, DADissenterRef dissenter, void *ctx) {
    (void)disk;
    DAClaimResult *r = (DAClaimResult *)ctx;
    r->ok = (dissenter == NULL);
    __atomic_store_n(&r->done, 1, __ATOMIC_RELEASE);
    dispatch_semaphore_signal(r->sem);
    da_claim_result_release(r);
}

// Best-effort: claim the disk and refuse its mounts, waiting up to `wait_ms` (0: ask and go on).
// Returns 1 if claimed, 0 if not (go on: ObtainExclusiveAccess is the gate), SHIM_CANCELLED
// after a Stop (the caller closes and returns it).
static int da_hold(const char *bsd_name, uint32_t wait_ms, const volatile uint8_t *cancel) {
    // Hold the lock only for the g_da_bsd / g_handle field mutations below; it
    // is dropped before the bounded claim wait so legit claim waits aren't
    // serialized behind it (and re-taken just to publish g_handle.da_claimed).
    pthread_mutex_lock(&g_handle_lock);
    strncpy(g_da_bsd, bsd_name, sizeof(g_da_bsd) - 1);
    g_da_bsd[sizeof(g_da_bsd) - 1] = 0;

    g_handle.da_queue = dispatch_queue_create("io.freemkv.da", DISPATCH_QUEUE_SERIAL);
    if (!g_handle.da_queue) { pthread_mutex_unlock(&g_handle_lock); return 0; }
    g_handle.da_session = DASessionCreate(kCFAllocatorDefault);
    if (!g_handle.da_session) { pthread_mutex_unlock(&g_handle_lock); return 0; }
    DASessionSetDispatchQueue(g_handle.da_session, g_handle.da_queue);
    g_handle.da_disk =
        DADiskCreateFromBSDName(kCFAllocatorDefault, g_handle.da_session, bsd_name);
    if (!g_handle.da_disk) { pthread_mutex_unlock(&g_handle_lock); return 0; }

    DARegisterDiskMountApprovalCallback(g_handle.da_session, NULL, da_mount_approval, NULL);

    DAClaimResult *r = malloc(sizeof(DAClaimResult));
    if (!r) { pthread_mutex_unlock(&g_handle_lock); return 0; }
    r->sem = dispatch_semaphore_create(0);
    r->ok = 0;
    r->done = 0;
    r->rc = 2; // one ref held here, one for the async da_claim_done callback
    DADiskClaim(g_handle.da_disk, kDADiskClaimOptionDefault,
        da_claim_release, NULL, da_claim_done, r);
    pthread_mutex_unlock(&g_handle_lock);

    // Bounded wait so a wedged DA can't hang open(). On timeout the
    // callback may still fire: keep our ref in da_pending for da_release,
    // which reaps it (and unclaims a late success) once callbacks are stopped.
    int claimed = 0;
    int waited = sliced_sem_wait(r->sem, wait_ms, cancel);
    int timed_out = waited != 0;
    if (!timed_out) {
        claimed = r->ok;
        da_claim_result_release(r);
    }

    pthread_mutex_lock(&g_handle_lock);
    g_handle.da_claimed = claimed;
    if (timed_out) {
        if (g_handle.da_pending) da_claim_result_release(g_handle.da_pending);
        g_handle.da_pending = r;
    }
    pthread_mutex_unlock(&g_handle_lock);
    return waited == SHIM_CANCELLED ? SHIM_CANCELLED : claimed;
}

static void da_noop(void *ctx) { (void)ctx; }

static void da_release(void) {
    // Detach the DA state under the lock, tear it down outside it: draining the
    // queue runs da_mount_approval, which takes g_handle_lock itself.
    pthread_mutex_lock(&g_handle_lock);
    DASessionRef session = g_handle.da_session;
    DADiskRef disk = g_handle.da_disk;
    dispatch_queue_t queue = g_handle.da_queue;
    int claimed = g_handle.da_claimed;
    DAClaimResult *pending = g_handle.da_pending;
    g_handle.da_session = NULL;
    g_handle.da_disk = NULL;
    g_handle.da_queue = NULL;
    g_handle.da_claimed = 0;
    g_handle.da_pending = NULL;
    pthread_mutex_unlock(&g_handle_lock);

    if (session) DAUnregisterCallback(session, (void *)da_mount_approval, NULL);
    if (disk && claimed) DADiskUnclaim(disk);
    if (session) DASessionSetDispatchQueue(session, NULL);
    // No callback is scheduled past this point; flush any already in flight.
    if (queue) dispatch_sync_f(queue, NULL, da_noop);
    if (pending) {
        if (__atomic_load_n(&pending->done, __ATOMIC_ACQUIRE)) {
            // Late success: the claim is held even though da_hold gave up.
            if (disk && pending->ok) DADiskUnclaim(disk);
        } else {
            // Never delivered now: drop the callback's reference too.
            da_claim_result_release(pending);
        }
        da_claim_result_release(pending);
    }
    if (disk) CFRelease(disk);
    if (session) CFRelease(session);
    if (queue) dispatch_release(queue);
}

// ── Disks that appear, go or are mounted ──────────────────────────────────

// Waits for what DiskArbitration tells about any disk.
typedef struct {
    DASessionRef         session;
    dispatch_queue_t     queue;
    dispatch_semaphore_t sem;
} DiskEvents;

static void disk_came_or_went(DADiskRef disk, void *ctx) {
    (void)disk;
    dispatch_semaphore_signal(((DiskEvents *)ctx)->sem);
}

static void disk_mounted_or_not(DADiskRef disk, CFArrayRef keys, void *ctx) {
    (void)disk; (void)keys;
    dispatch_semaphore_signal(((DiskEvents *)ctx)->sem);
}

void shim_disk_events_end(DiskEvents *e) {
    if (!e) return;
    if (e->session) {
        DAUnregisterCallback(e->session, (void *)disk_came_or_went, e);
        DAUnregisterCallback(e->session, (void *)disk_mounted_or_not, e);
        DASessionSetDispatchQueue(e->session, NULL);
    }
    // No callback is scheduled past this point; flush any already in flight.
    if (e->queue) dispatch_sync_f(e->queue, NULL, da_noop);
    if (e->session) CFRelease(e->session);
    if (e->queue) dispatch_release(e->queue);
    if (e->sem) dispatch_release(e->sem);
    free(e);
}

// Listens from now on; NULL if DiskArbitration is not to be had. End it with shim_disk_events_end.
DiskEvents *shim_disk_events_begin(void) {
    DiskEvents *e = calloc(1, sizeof(*e));
    if (!e) return NULL;
    e->sem = dispatch_semaphore_create(0);
    e->queue = dispatch_queue_create("io.freemkv.disks", DISPATCH_QUEUE_SERIAL);
    e->session = DASessionCreate(kCFAllocatorDefault);
    if (!e->sem || !e->queue || !e->session) {
        shim_disk_events_end(e);
        return NULL;
    }
    DARegisterDiskAppearedCallback(e->session, NULL, disk_came_or_went, e);
    DARegisterDiskDisappearedCallback(e->session, NULL, disk_came_or_went, e);
    DARegisterDiskDescriptionChangedCallback(e->session, NULL,
        kDADiskDescriptionWatchVolumePath, disk_mounted_or_not, e);
    DASessionSetDispatchQueue(e->session, e->queue);
    return e;
}

// Waits up to `ms` for news. 1 if some came since the last call, 0 if the time is over.
int shim_disk_events_wait(DiskEvents *e, uint32_t ms) {
    dispatch_time_t end = dispatch_time(DISPATCH_TIME_NOW, (int64_t)ms * (int64_t)NSEC_PER_MSEC);
    if (dispatch_semaphore_wait(e->sem, end) != 0) return 0;
    // All that is known by now is one piece of news.
    while (dispatch_semaphore_wait(e->sem, DISPATCH_TIME_NOW) == 0) {}
    return 1;
}

// ── Public API ────────────────────────────────────────────────────────────

// The IOReturn/HRESULT behind the last negative shim_open_exclusive result (0 if none).
static volatile int32_t g_last_open_kr;
// Selftest only: an unresolved BSD selector resolves to a stand-in service.
static volatile int g_selftest_fake_optical;

int32_t shim_last_open_kr(void) { return g_last_open_kr; }

// Unmounts begun by shim_open; the selftests check that a quick open begins none.
static volatile int g_unmounts;
// Selftest only: the unmount step runs a command that does not end by itself.
static volatile int g_selftest_wedge_unmount;

// Take exclusive access: up to 10 attempts SHIM_SETTLE_MS apart while the unmount is not yet
// released, or a single one when `quick`; no wait for another goes past `end_ns` (0: none).
// SHIM_CANCELLED on cancel; else 0, with the last attempt's result in `kr_out`.
static int obtain_exclusive(SCSITaskDeviceInterface **scsi, int quick,
                            const volatile uint8_t *cancel, uint64_t end_ns,
                            kern_return_t *kr_out) {
    int attempts = quick ? 1 : 10;
    for (int attempt = 1; attempt <= attempts; attempt++) {
        diagnostic("stage=ObtainExclusiveAccess attempt=%d", attempt);
        *kr_out = (*scsi)->ObtainExclusiveAccess(scsi);
        diagnostic_result("ObtainExclusiveAccess", *kr_out);
        if (*kr_out == kIOReturnSuccess || quick) return 0;
        if (attempt == attempts) break;
        if (shim_left_ms(end_ns, SHIM_SETTLE_MS) < SHIM_SETTLE_MS) break;
        if (sliced_sleep(SHIM_SETTLE_MS, cancel) == SHIM_CANCELLED) return SHIM_CANCELLED;
    }
    return shim_cancelled(cancel) ? SHIM_CANCELLED : 0;
}

// `quick`: one attempt that waits for nothing (no unmount, no access retry, no claim wait), for
// a caller with no token to stop it. It fails where the disc has been mounted again.
static int shim_open(const char *selector, const volatile uint8_t *cancel, int quick,
                     uint64_t end_ns) {
    kern_return_t kr;
    HRESULT hr;
    SInt32 score = 0;

    // Serialize the whole g_handle read-modify-write below: the entry guard is a
    // check-then-act TOCTOU, and a concurrent shim_close must not tear down scsi/
    // mmc/plugin mid-setup. Released before the self-locking da_hold (5 s wait).
    pthread_mutex_lock(&g_handle_lock);
    g_last_open_kr = 0;
    diagnostic("open selector=%s pid=%d euid=%d", selector, getpid(), geteuid());
    diagnostic_launch();

    // A Stop before the open does nothing at all: no unmount is started.
    if (shim_cancelled(cancel)) {
        pthread_mutex_unlock(&g_handle_lock);
        return SHIM_CANCELLED;
    }

    if (g_handle.exclusive && g_handle.scsi) {
        pthread_mutex_unlock(&g_handle_lock);
        return 0;
    }

    // The selector is user-supplied: resolve it to an optical drive BEFORE
    // unmounting, so a wrong /dev/diskN never touches another disk.
    if (strlen(selector) >= 32) {
        pthread_mutex_unlock(&g_handle_lock);
        return -1;
    }
    uint64_t registry_id = 0;
    int is_registry_selector = parse_registry_id_selector(selector, &registry_id);
    char bsd_name[32] = {0};
    io_service_t svc = 0;
    mach_port_t mp = shim_main_port();
    if (is_registry_selector) {
        svc = find_bdsvc_by_registry_id(mp, registry_id);
        if (svc) {
            // With an empty tray there is no BSD disk to unmount or claim.
            bdsvc_to_bsd_name(svc, bsd_name, sizeof(bsd_name));
        }
    } else {
        svc = find_bdsvc_by_bsd_name(mp, selector);
        if (!svc) svc = find_bdsvc_from_iomedia(mp, selector);
        if (!svc && g_selftest_fake_optical) svc = IORegistryGetRootEntry(mp);
        if (svc) strlcpy(bsd_name, selector, sizeof(bsd_name));
    }
    if (!svc) {
        diagnostic("stage=resolve_service result=not_found");
        pthread_mutex_unlock(&g_handle_lock);
        return -1;
    }

    diagnostic_service(svc);
    diagnostic("resolved BSD name=%s; empty means no media node to unmount/claim", bsd_name);

    // Unmount via diskutil, invoked directly with posix_spawn (no shell) so the
    // BSD device name is a discrete argv element and never shell syntax. Only a
    // name confirmed to belong to an optical drive above reaches this point. A
    // killed unmount is fine: ObtainExclusiveAccess below is the real gate (-5).
    // No settle sleep after it: a drive not yet released is waited for by the
    // ObtainExclusiveAccess retry loop, so a prompt unmount costs no fixed delay.
    uint32_t unmount_ms = shim_left_ms(end_ns, SHIM_DISKUTIL_BUDGET_MS);
    if (bsd_name[0] && !quick && unmount_ms) {
        if (unmount_ms < SHIM_UNMOUNT_MIN_MS) unmount_ms = SHIM_UNMOUNT_MIN_MS;
        g_unmounts++;
        char *const argv[] = {
            "diskutil", "unmountDisk", "force", bsd_name, NULL
        };
        char *const wedged[] = { "sleep", "30", NULL };
        int wedge = g_selftest_wedge_unmount;
        // On cancel run_and_reap has killed and reaped diskutil (§2.9 M2); a cancel that
        // lands as the unmount ends still stops the open before the drive is claimed.
        int unmount_result = run_and_reap(wedge ? "/bin/sleep" : "/usr/sbin/diskutil",
                                          wedge ? wedged : argv,
                                          unmount_ms, cancel, NULL);
        if (unmount_result == SHIM_CANCELLED || shim_cancelled(cancel)) {
            IOObjectRelease(svc);
            pthread_mutex_unlock(&g_handle_lock);
            return SHIM_CANCELLED;
        }
        if (unmount_result != 0) {
            diagnostic("stage=unmount result=%d (1: killed at its time limit, -1: not started)",
                       unmount_result);
        }
    }

    diagnostic("stage=IOCreatePlugInInterfaceForService requested=kIOMMCDeviceUserClientTypeID interface=kIOCFPlugInInterfaceID");
    kr = IOCreatePlugInInterfaceForService(svc,
        kIOMMCDeviceUserClientTypeID, kIOCFPlugInInterfaceID,
        &g_handle.plugin, &score);
    diagnostic_result("IOCreatePlugInInterfaceForService", kr);
    diagnostic("plugin_present=%d score=%d", g_handle.plugin != NULL, (int)score);
    uint64_t held_id = 0;
    IORegistryEntryGetRegistryEntryID(svc, &held_id);
    IOObjectRelease(svc);

    if (kr != KERN_SUCCESS || !g_handle.plugin) {
        g_last_open_kr = (int32_t)kr;
        pthread_mutex_unlock(&g_handle_lock);
        return -2;
    }

    hr = (*g_handle.plugin)->QueryInterface(g_handle.plugin,
        CFUUIDGetUUIDBytes(kIOMMCDeviceInterfaceID), (LPVOID *)&g_handle.mmc);
    diagnostic("stage=QueryInterface requested=kIOMMCDeviceInterfaceID HRESULT=0x%08x interface_present=%d", (unsigned)hr, g_handle.mmc != NULL);
    if (hr != S_OK || !g_handle.mmc) {
        g_last_open_kr = (int32_t)hr;
        diagnostic_result("IODestroyPlugInInterface", IODestroyPlugInInterface(g_handle.plugin));
        g_handle.plugin = NULL;
        pthread_mutex_unlock(&g_handle_lock);
        return -3;
    }

    g_handle.scsi = (*g_handle.mmc)->GetSCSITaskDeviceInterface(g_handle.mmc);
    diagnostic("stage=GetSCSITaskDeviceInterface interface_present=%d", g_handle.scsi != NULL);
    if (!g_handle.scsi) {
        g_last_open_kr = (int32_t)kIOReturnNoDevice;
        (*g_handle.mmc)->Release(g_handle.mmc);
        diagnostic_result("IODestroyPlugInInterface", IODestroyPlugInInterface(g_handle.plugin));
        g_handle.mmc = NULL;
        g_handle.plugin = NULL;
        pthread_mutex_unlock(&g_handle_lock);
        return -4;
    }

    int cancelled =
        obtain_exclusive(g_handle.scsi, quick, cancel, end_ns, &kr) == SHIM_CANCELLED;
    if (kr != kIOReturnSuccess) {
        g_last_open_kr = (int32_t)kr;
        (*g_handle.scsi)->Release(g_handle.scsi);
        (*g_handle.mmc)->Release(g_handle.mmc);
        diagnostic_result("IODestroyPlugInInterface", IODestroyPlugInInterface(g_handle.plugin));
        g_handle.scsi = NULL;
        g_handle.mmc = NULL;
        g_handle.plugin = NULL;
        pthread_mutex_unlock(&g_handle_lock);
        return cancelled ? SHIM_CANCELLED : -5;
    }

    g_handle.exclusive = 1;
    __atomic_store_n(&g_held_id, held_id, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&g_handle_lock);

    // Claim the disk now that we hold the drive, so DA can't remount it during
    // the read. Best-effort: a failed claim does not fail the open (we already
    // have exclusive SCSI access and the disc is unmounted).
    //
    // TOCTOU note: the lock is released above, so a concurrent shim_close could
    // tear g_handle down in the gap before da_hold runs. That is SAFE, not a
    // use-after-free: da_hold re-takes g_handle_lock and builds its
    // DiskArbitration state (da_queue / da_session / da_disk) from scratch,
    // entirely under the lock and keyed only off its bsd_name argument — it never
    // dereferences a g_handle field it read before acquiring the lock, so a
    // teardown in the gap just leaves fresh state to overwrite. If any of those
    // allocations fails it returns early (0 → no claim). The lock is deliberately
    // NOT held across da_hold's self-locking claim wait (up to 5 s), which would
    // serialize every open behind it.
    // A cancel during the claim wait undoes the whole open; da_release reaps the pending claim.
    uint32_t claim_ms = quick ? 0 : shim_left_ms(end_ns, SHIM_DA_CLAIM_MS);
    int claimed = bsd_name[0] ? da_hold(bsd_name, claim_ms, cancel) : 1;
    if (claimed == SHIM_CANCELLED) {
        shim_close();
        return SHIM_CANCELLED;
    }
    // Without a wait the answer is not known yet.
    if (!claimed && claim_ms) {
        diagnostic("stage=DADiskClaim result=not_claimed; the system may mount the disc again");
    }

    return 0;
}

int shim_open_exclusive(const char *selector, const volatile uint8_t *cancel) {
    return shim_open(selector, cancel, 0, 0);
}

// The full open for a caller that has `budget_ms` left: no wait goes on past it, but that an
// unmount begun with any time left gets SHIM_UNMOUNT_MIN_MS.
int shim_open_within(const char *selector, const volatile uint8_t *cancel, uint32_t budget_ms) {
    return shim_open(selector, cancel, 0, shim_now_ns() + (uint64_t)budget_ms * NSEC_PER_MSEC);
}

// One attempt at a drive already resolved once, without waiting; see shim_open.
int shim_open_quick(const char *selector) {
    return shim_open(selector, NULL, 1, 0);
}

void shim_close(void) {
    da_release(); // takes g_handle_lock on its own; keep it out of the region below
    pthread_mutex_lock(&g_handle_lock);
    if (g_handle.exclusive && g_handle.scsi) {
        diagnostic_result("ReleaseExclusiveAccess",
            (*g_handle.scsi)->ReleaseExclusiveAccess(g_handle.scsi));
    }
    if (g_handle.scsi) {
        (*g_handle.scsi)->Release(g_handle.scsi);
        g_handle.scsi = NULL;
    }
    if (g_handle.mmc) {
        (*g_handle.mmc)->Release(g_handle.mmc);
        g_handle.mmc = NULL;
    }
    if (g_handle.plugin) {
        diagnostic_result("IODestroyPlugInInterface", IODestroyPlugInInterface(g_handle.plugin));
        g_handle.plugin = NULL;
    }
    g_handle.exclusive = 0;
    g_da_bsd[0] = 0;
    __atomic_store_n(&g_held_id, 0, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&g_handle_lock);
}

int shim_execute(const unsigned char *cdb, unsigned char cdb_len,
                 void *buf, unsigned int buf_len, int data_in,
                 unsigned char *sense_out, unsigned int sense_len,
                 unsigned char *task_status_out, unsigned char *service_response_out,
                 unsigned long long *transfer_count,
                 unsigned int timeout_ms) {
    if (!g_handle.scsi) return -1;

    SCSITaskInterface **task = (*g_handle.scsi)->CreateSCSITask(g_handle.scsi);
    if (!task) return -2;

    SCSICommandDescriptorBlock cdb_buf;
    memset(&cdb_buf, 0, sizeof(cdb_buf));
    memcpy(&cdb_buf, cdb, cdb_len);

    // The task keeps a pointer to this until it has run.
    SCSITaskSGElement sg;
    memset(&sg, 0, sizeof(sg));

    IOReturn set = (*task)->SetCommandDescriptorBlock(task, cdb_buf, cdb_len);
    if (set != kIOReturnSuccess) {
        diagnostic_result("SetCommandDescriptorBlock", set);
        (*task)->Release(task);
        return (int)set;
    }

    if (buf_len > 0 && buf) {
        sg.address = (UInt64)(uintptr_t)buf;
        sg.length = buf_len;
        set = (*task)->SetScatterGatherEntries(task, &sg, 1, buf_len,
            data_in ? kSCSIDataTransfer_FromTargetToInitiator
                    : kSCSIDataTransfer_FromInitiatorToTarget);
        if (set != kIOReturnSuccess) {
            diagnostic_result("SetScatterGatherEntries", set);
            (*task)->Release(task);
            return (int)set;
        }
    } else {
        set = (*task)->SetScatterGatherEntries(task, NULL, 0, 0,
            kSCSIDataTransfer_NoDataTransfer);
        if (set != kIOReturnSuccess) diagnostic_result("SetScatterGatherEntries", set);
    }

    // §2.9 M1: the caller's timeout_ms, not a fixed 30 s. SCSITaskLib.h SetTimeoutDuration:
    // "The timeout duration is counted in milliseconds."
    set = (*task)->SetTimeoutDuration(task, timeout_ms);
    if (set != kIOReturnSuccess) diagnostic_result("SetTimeoutDuration", set);

    SCSI_Sense_Data sense;
    memset(&sense, 0, sizeof(sense));
    SCSITaskStatus status = 0xFF;
    SCSIServiceResponse service_response = kSCSIServiceResponse_TASK_COMPLETE;
    UInt64 count = 0;

    IOReturn kr = (*task)->ExecuteTaskSync(task, &sense, &status, &count);
    if (kr == kIOReturnSuccess && (*task)->GetSCSIServiceResponse) {
        SCSIServiceResponse sr = kSCSIServiceResponse_TASK_COMPLETE;
        if ((*task)->GetSCSIServiceResponse(task, &sr) == kIOReturnSuccess) {
            service_response = sr;
        }
    }

    if (sense_out && sense_len > 0) {
        size_t copy = sense_len < sizeof(sense) ? sense_len : sizeof(sense);
        memcpy(sense_out, &sense, copy);
    }
    if (task_status_out) *task_status_out = (unsigned char)status;
    if (service_response_out) *service_response_out = (unsigned char)service_response;
    if (transfer_count) *transfer_count = count;

    (*task)->Release(task);

    return (int)kr;
}

// ── Registry-based media-presence probe ───────────────────────────────────
//
// "Is a disc inserted?" answered from the IOKit registry alone: no exclusive
// access, no unmount, no SCSI command, no state change of any kind.
//
// Apple's IOStorageFamily publishes an IOMedia object for a removable device
// only while media is present, and tears it down on eject — that is the
// documented media lifecycle (Apple, "Mass Storage Device Driver Programming
// Guide": Media Objects / media arrival and removal). So the presence of an
// IOMedia whose "BSD Name" is the requested device IS the presence of a disc.

// Whether the optical service `svc` has a medium: 1 yes, 0 no, 2 held by this process.
static int media_result(io_service_t svc) {
    char bsd_name[32] = {0};
    if (bdsvc_to_bsd_name(svc, bsd_name, sizeof(bsd_name)) && bsd_name[0]) return 1;
    uint64_t held = __atomic_load_n(&g_held_id, __ATOMIC_ACQUIRE);
    uint64_t id = 0;
    if (held && IORegistryEntryGetRegistryEntryID(svc, &id) == KERN_SUCCESS && id == held) return 2;
    return 0;
}

// Returns 1 (media present), 0 (no media), 2 (held by this process, which hides the media),
// -1 (IOKit unavailable) or -2 (the selector names no optical drive). No unmount, no claim, no
// SCSI command.
int shim_media_present(const char *selector) {
    mach_port_t mp = shim_main_port();

    uint64_t registry_id = 0;
    if (parse_registry_id_selector(selector, &registry_id)) {
        int failed = 0;
        io_service_t svc = visit_optical_services(mp, visit_registry_id, &registry_id, &failed);
        if (!svc) return failed ? -1 : -2;
        int result = media_result(svc);
        IOObjectRelease(svc);
        return result;
    }

    // First: a held drive's media node is gone, and its name goes to the next disk attached.
    if (pthread_mutex_trylock(&g_handle_lock) == 0) {
        int ours = g_handle.exclusive && g_da_bsd[0] && strcmp(g_da_bsd, selector) == 0;
        pthread_mutex_unlock(&g_handle_lock);
        if (ours) return 2;
    }

    CFMutableDictionaryRef matching = IOServiceMatching("IOMedia");
    if (!matching) return -1;

    io_iterator_t iter;
    // Consumes `matching` whether it succeeds or fails.
    if (IOServiceGetMatchingServices(mp, matching, &iter) != KERN_SUCCESS) return -1;

    int found = 0;
    io_service_t media;
    while ((media = IOIteratorNext(iter)) != 0) {
        char name[64];
        if (registry_entry_bsd_name(media, name, sizeof(name))
            && strcmp(name, selector) == 0)
        {
            io_service_t svc = optical_service_of_media(media);
            found = svc ? 1 : -2;
            if (svc) IOObjectRelease(svc);
        }
        IOObjectRelease(media);
        if (found) break;
    }

    // Drain the rest so no entry is leaked when we broke early.
    while ((media = IOIteratorNext(iter)) != 0) {
        IOObjectRelease(media);
    }
    IOObjectRelease(iter);
    return found;
}

// ── Registry-based drive enumeration ──────────────────────────────────────
//
// Walks optical (BD/DVD/CD) service entries in the IOKit registry. No exclusive
// access, no SCSI commands, no unmounts. Returns up to max_entries drives, and sets
// `incomplete` if the registry could not be read in full.

typedef struct { ShimDriveInfo *out; int count; int max; } ListCtx;

static int visit_list(io_service_t svc, void *ctx) {
    ListCtx *lc = (ListCtx *)ctx;
    ShimDriveInfo *info = &lc->out[lc->count];
    memset(info, 0, sizeof(*info));

    bdsvc_device_info(svc, info);
    // IOMedia (and its diskN name) disappears during exclusive access. The
    // optical service survives: always use its ID so a busy drive cannot be
    // enumerated as a second, apparently empty drive after opening it.
    registry_id_selector(svc, info->device_selector, sizeof(info->device_selector));
    // Present while a disc is in the drive, mounted or not, and no process holds the drive exclusively.
    bdsvc_to_bsd_name(svc, info->bsd_name, sizeof(info->bsd_name));
    if (info->device_selector[0]) lc->count++;
    return lc->count >= lc->max ? 2 : 0;
}

int shim_list_drives(ShimDriveInfo *out, int max_entries, int *incomplete) {
    mach_port_t mp = shim_main_port();
    if (incomplete) *incomplete = 1;
    if (max_entries <= 0) return 0;

    ListCtx lc = { out, 0, max_entries };
    int failed = 0;
    visit_optical_services(mp, visit_list, &lc, &failed);
    if (incomplete) *incomplete = failed;
    return lc.count;
}

// The nearest USB device above the drive an `ioreg:` selector names: the drive or its bridge,
// never the hub it is plugged into. 0 for none; else the caller releases it.
static io_registry_entry_t usb_device_of(const char *selector) {
    mach_port_t mp = shim_main_port();
    uint64_t registry_id = 0;
    if (!parse_registry_id_selector(selector, &registry_id)) return 0;

    io_registry_entry_t entry = find_bdsvc_by_registry_id(mp, registry_id);
    while (entry && !IOObjectConformsTo(entry, "IOUSBHostDevice")
           && !IOObjectConformsTo(entry, "IOUSBDevice")) {
        io_registry_entry_t parent = 0;
        kern_return_t kr = IORegistryEntryGetParentEntry(entry, kIOServicePlane, &parent);
        IOObjectRelease(entry);
        entry = kr == KERN_SUCCESS ? parent : 0;
    }
    return entry;
}

// The port that USB device is on (its locationID: bus and hub ports, the same each time a
// device enumerates there). Returns 1 with `out` set, else 0.
int shim_drive_port(const char *selector, uint32_t *out) {
    if (!out) return 0;
    *out = 0;
    io_registry_entry_t entry = usb_device_of(selector);
    if (!entry) return 0;
    CFTypeRef location = IORegistryEntryCreateCFProperty(entry, CFSTR("locationID"),
        kCFAllocatorDefault, 0);
    IOObjectRelease(entry);
    int64_t value = 0;
    int ok = location && CFGetTypeID(location) == CFNumberGetTypeID()
        && CFNumberGetValue((CFNumberRef)location, kCFNumberSInt64Type, &value);
    if (location) CFRelease(location);
    if (ok) *out = (uint32_t)value;
    return ok ? 1 : 0;
}

// The USB serial number of that device, for telling identical drives apart. Returns 1 with
// `out` filled, else 0 with it empty.
int shim_drive_serial(const char *selector, char *out, size_t out_len) {
    if (!out || out_len == 0) return 0;
    out[0] = 0;
    io_registry_entry_t entry = usb_device_of(selector);
    if (!entry) return 0;
    CFTypeRef serial = IORegistryEntryCreateCFProperty(entry, CFSTR("USB Serial Number"),
        kCFAllocatorDefault, 0);
    IOObjectRelease(entry);
    int ok = cfstring_to_cstr(serial, out, out_len);
    if (serial) CFRelease(serial);
    if (!ok) out[0] = 0;
    return ok;
}

// ── shim_selftest hooks (stop design §5.1 LM1) ────────────────────────────
//
// Entry points for macos.rs's `shim_selftest_*` tests. They drive the same static
// helpers shim_open_exclusive uses, so no drive is needed (qa release-tests, D6).

__attribute__((visibility("hidden"))) int shim_selftest_wait_slice_ms(void) { return SHIM_WAIT_SLICE_MS; }

__attribute__((visibility("hidden"))) int shim_selftest_sleep(unsigned int ms, const volatile uint8_t *cancel) {
    return sliced_sleep(ms, cancel);
}

// A fresh semaphore, signalled up front when `signalled` is set, waited on like the DA claim.
__attribute__((visibility("hidden"))) int shim_selftest_sem_wait(unsigned int ms, int signalled, const volatile uint8_t *cancel) {
    dispatch_semaphore_t sem = dispatch_semaphore_create(0);
    if (!sem) return -1;
    if (signalled) dispatch_semaphore_signal(sem);
    int rc = sliced_sem_wait(sem, ms, cancel);
    dispatch_release(sem);
    return rc;
}

__attribute__((visibility("hidden"))) int shim_selftest_run_and_reap(const char *path, const char *arg, unsigned int budget_ms,
                               const volatile uint8_t *cancel, int *pid_out) {
    char *const argv[] = { (char *)path, (char *)arg, NULL };
    pid_t pid = 0;
    int rc = run_and_reap(path, argv, budget_ms, cancel, &pid);
    if (pid_out) *pid_out = (int)pid;
    return rc;
}

// 1 once `pid` is reaped. wait(2) ECHILD: "The process specified by pid does not exist or
// is not a child of the calling process". A zombie is reaped here and reported as 0.
__attribute__((visibility("hidden"))) int shim_selftest_reaped(int pid) {
    int status;
    errno = 0;
    return waitpid((pid_t)pid, &status, WNOHANG) < 0 && errno == ECHILD;
}

// A fake SCSITaskDeviceInterface that records the timeout shim_execute sets on its task.
static volatile UInt32 g_selftest_timeout_ms;

static ULONG selftest_release(void *self) { (void)self; return 0; }
static IOReturn selftest_release_exclusive(void *self) { (void)self; return kIOReturnSuccess; }
static IOReturn selftest_set_cdb(void *task, UInt8 *cdb, UInt8 size) {
    (void)task; (void)cdb; (void)size; return kIOReturnSuccess;
}
static volatile IOReturn g_selftest_sg_kr;
static IOReturn selftest_set_sg(void *task, SCSITaskSGElement *sg, UInt8 entries,
                                UInt64 count, UInt8 direction) {
    (void)task; (void)sg; (void)entries; (void)count; (void)direction; return g_selftest_sg_kr;
}
static IOReturn selftest_set_timeout(void *task, UInt32 ms) {
    (void)task; g_selftest_timeout_ms = ms; return kIOReturnSuccess;
}
// The fake's ObtainExclusiveAccess: always held elsewhere, each attempt counted.
static volatile int g_selftest_obtain_attempts;
static IOReturn selftest_obtain_busy(void *self) {
    (void)self; g_selftest_obtain_attempts++; return kIOReturnExclusiveAccess;
}
// What the fake's ExecuteTaskSync reports; defaults to success (GOOD, TASK_COMPLETE, 0 bytes, no sense).
static volatile IOReturn g_selftest_kr;
static volatile SCSITaskStatus g_selftest_status;
static volatile SCSIServiceResponse g_selftest_service_response = kSCSIServiceResponse_TASK_COMPLETE;
static volatile UInt64 g_selftest_count;
static UInt8 g_selftest_sense[32];

static IOReturn selftest_execute(void *task, SCSI_Sense_Data *sense, SCSITaskStatus *status,
                                 UInt64 *count) {
    (void)task;
    *status = g_selftest_status;
    *count = g_selftest_count;
    memcpy(sense, g_selftest_sense, sizeof(*sense) < sizeof(g_selftest_sense) ? sizeof(*sense) : sizeof(g_selftest_sense));
    return g_selftest_kr;
}

static IOReturn selftest_get_service_response(void *task, SCSIServiceResponse *out_sr) {
    (void)task;
    if (out_sr) *out_sr = g_selftest_service_response;
    return kIOReturnSuccess;
}

static SCSITaskInterface g_selftest_task_vt = {
    .Release = selftest_release,
    .SetCommandDescriptorBlock = selftest_set_cdb,
    .SetScatterGatherEntries = selftest_set_sg,
    .SetTimeoutDuration = selftest_set_timeout,
    .ExecuteTaskSync = selftest_execute,
    .GetSCSIServiceResponse = selftest_get_service_response,
};
static SCSITaskInterface *g_selftest_task = &g_selftest_task_vt;

static SCSITaskInterface **selftest_create_task(void *self) { (void)self; return &g_selftest_task; }

static SCSITaskDeviceInterface g_selftest_device_vt = {
    .Release = selftest_release,
    .ObtainExclusiveAccess = selftest_obtain_busy,
    .ReleaseExclusiveAccess = selftest_release_exclusive,
    .CreateSCSITask = selftest_create_task,
};
static SCSITaskDeviceInterface *g_selftest_device = &g_selftest_device_vt;

// Install the fake as the open handle; shim_close tears it down. -1 if a handle is open.
__attribute__((visibility("hidden"))) int shim_selftest_install_fake_device(void) {
    pthread_mutex_lock(&g_handle_lock);
    if (g_handle.scsi) { pthread_mutex_unlock(&g_handle_lock); return -1; }
    g_handle.scsi = &g_selftest_device;
    g_handle.exclusive = 1;
    g_selftest_timeout_ms = 0;
    g_selftest_sg_kr = kIOReturnSuccess;
    g_selftest_kr = kIOReturnSuccess;
    g_selftest_status = kSCSITaskStatus_GOOD;
    g_selftest_service_response = kSCSIServiceResponse_TASK_COMPLETE;
    g_selftest_count = 0;
    memset(g_selftest_sense, 0, sizeof(g_selftest_sense));
    pthread_mutex_unlock(&g_handle_lock);
    return 0;
}

// The held drive's `diskN` name; shim_close clears it.
__attribute__((visibility("hidden"))) void shim_selftest_hold_name(const char *bsd_name) {
    pthread_mutex_lock(&g_handle_lock);
    strlcpy(g_da_bsd, bsd_name, sizeof(g_da_bsd));
    pthread_mutex_unlock(&g_handle_lock);
}

// Sets what the fake device's next tasks report: IOReturn, SCSI status, bytes moved, and
// (32 bytes, or NULL for none) the sense data. Resets serviceResponse to TASK_COMPLETE.
__attribute__((visibility("hidden"))) void shim_selftest_set_execute(int kr, unsigned char status,
                                                                     unsigned long long count,
                                                                     const unsigned char *sense) {
    g_selftest_sg_kr = kIOReturnSuccess;
    g_selftest_kr = (IOReturn)kr;
    g_selftest_status = (SCSITaskStatus)status;
    g_selftest_service_response = kSCSIServiceResponse_TASK_COMPLETE;
    g_selftest_count = count;
    memset(g_selftest_sense, 0, sizeof(g_selftest_sense));
    if (sense) memcpy(g_selftest_sense, sense, sizeof(g_selftest_sense));
}

// Sets what the fake task's SetScatterGatherEntries returns, until the next set_execute.
__attribute__((visibility("hidden"))) void shim_selftest_set_sg_result(int kr) {
    g_selftest_sg_kr = (IOReturn)kr;
}

// Overrides the SCSIServiceResponse reported by the fake task (e.g.,
// kSCSIServiceResponse_SERVICE_DELIVERY_OR_TARGET_FAILURE = 1).
__attribute__((visibility("hidden"))) void shim_selftest_set_service_response(unsigned char sr) {
    g_selftest_service_response = (SCSIServiceResponse)sr;
}

// Makes shim_open_exclusive treat any BSD selector as an optical drive (its
// plugin creation then fails), so a cancel in the unmount/settle wait is testable.
__attribute__((visibility("hidden"))) void shim_selftest_fake_optical(int on) { g_selftest_fake_optical = on; }

__attribute__((visibility("hidden"))) void shim_selftest_wedge_unmount(int on) { g_selftest_wedge_unmount = on; }


__attribute__((visibility("hidden"))) unsigned int shim_selftest_last_timeout_ms(void) { return g_selftest_timeout_ms; }

// Unmounts shim_open has begun so far in this process.
__attribute__((visibility("hidden"))) int shim_selftest_unmounts(void) { return g_unmounts; }

// Runs the exclusive-access step on a drive another process holds; the attempts it made, or
// SHIM_CANCELLED.
__attribute__((visibility("hidden"))) int shim_selftest_obtain_busy(int quick, unsigned int budget_ms,
        const volatile uint8_t *cancel) {
    uint64_t end_ns = budget_ms ? shim_now_ns() + (uint64_t)budget_ms * NSEC_PER_MSEC : 0;
    kern_return_t kr = kIOReturnSuccess;
    g_selftest_obtain_attempts = 0;
    int rc = obtain_exclusive(&g_selftest_device, quick, cancel, end_ns, &kr);
    if (rc == SHIM_CANCELLED) return rc;
    return kr == kIOReturnExclusiveAccess ? g_selftest_obtain_attempts : 0;
}

// Runs the media question on the registry root, as a drive held by this process when `held`.
__attribute__((visibility("hidden"))) int shim_selftest_media_of_root(int held) {
    io_registry_entry_t root = IORegistryGetRootEntry(MACH_PORT_NULL);
    if (!root) return -1;
    uint64_t saved = __atomic_load_n(&g_held_id, __ATOMIC_ACQUIRE);
    uint64_t id = 0;
    if (held) IORegistryEntryGetRegistryEntryID(root, &id);
    __atomic_store_n(&g_held_id, id, __ATOMIC_RELEASE);
    int rc = media_result(root);
    __atomic_store_n(&g_held_id, saved, __ATOMIC_RELEASE);
    IOObjectRelease(root);
    return rc;
}

// Whether a mount of `bsd_name` would be refused while another drive, whose disc had that name,
// is held; -1 without DiskArbitration.
__attribute__((visibility("hidden"))) int shim_selftest_mount_refused(const char *bsd_name) {
    DASessionRef session = DASessionCreate(kCFAllocatorDefault);
    DADiskRef disk = session ? DADiskCreateFromBSDName(kCFAllocatorDefault, session, bsd_name) : NULL;
    int refused = -1;
    if (disk) {
        uint64_t saved = __atomic_load_n(&g_held_id, __ATOMIC_ACQUIRE);
        __atomic_store_n(&g_held_id, 1, __ATOMIC_RELEASE);
        strlcpy(g_da_bsd, bsd_name, sizeof(g_da_bsd));
        DADissenterRef d = da_mount_approval(disk, NULL);
        refused = d != NULL;
        if (d) CFRelease(d);
        g_da_bsd[0] = 0;
        __atomic_store_n(&g_held_id, saved, __ATOMIC_RELEASE);
        CFRelease(disk);
    }
    if (session) CFRelease(session);
    return refused;
}
