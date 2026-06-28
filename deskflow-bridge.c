/**
 * deskflow-uinput-bridge — C implementation
 *
 * Connects to a deskflow/Barrier server, creates uinput keyboard & mouse
 * devices, and translates Barrier protocol events into Linux input events.
 *
 * Compile:
 *   gcc -O2 -Wall -Wextra -o deskflow-bridge deskflow-bridge.c
 *
 * Run:
 *   ./deskflow-bridge [server_host [port [screen_name]]]
 *   # or via env: DESKFLOW_SERVER=192.168.100.101 DESKFLOW_PORT=24800
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include <unistd.h>
#include <sys/wait.h>
#include <errno.h>
#include <time.h>
#include <signal.h>

#include <sys/socket.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>

#include <linux/uinput.h>
#include <linux/input.h>

/* === Configuration === */
#define DEFAULT_SERVER     "192.168.100.101"
#define DEFAULT_PORT       24800
#define DEFAULT_SCREEN     "meskin-laptop"
#define SCREEN_WIDTH       1920
#define SCREEN_HEIGHT      1080
#define CLIPBOARD_FILE     "/tmp/deskflow-clipboard"
#define RECONNECT_DELAY_MS 5000
#define SOCKET_TIMEOUT_MS  1000   /* for poll() — 1s for responsive clipboard check */
#define MAX_MSG_SIZE       (64 * 1024)
#define MAX_KEY_STATE      512

/* === Logging macros === */
#define LOG_INFO(fmt, ...)  do { \
    struct timespec _ts_; clock_gettime(CLOCK_REALTIME, &_ts_); \
    char _tb_[32]; strftime(_tb_, sizeof(_tb_), "%H:%M:%S", localtime(&_ts_.tv_sec)); \
    fprintf(stderr, "%s.%03ld [INFO] " fmt "\n", _tb_, _ts_.tv_nsec / 1000000, ##__VA_ARGS__); \
} while (0)

#define LOG_WARN(fmt, ...)  do { \
    struct timespec _ts_; clock_gettime(CLOCK_REALTIME, &_ts_); \
    char _tb_[32]; strftime(_tb_, sizeof(_tb_), "%H:%M:%S", localtime(&_ts_.tv_sec)); \
    fprintf(stderr, "%s.%03ld [WARN] " fmt "\n", _tb_, _ts_.tv_nsec / 1000000, ##__VA_ARGS__); \
} while (0)

#define LOG_ERR(fmt, ...)   do { \
    struct timespec _ts_; clock_gettime(CLOCK_REALTIME, &_ts_); \
    char _tb_[32]; strftime(_tb_, sizeof(_tb_), "%H:%M:%S", localtime(&_ts_.tv_sec)); \
    fprintf(stderr, "%s.%03ld [ERR]  " fmt "\n", _tb_, _ts_.tv_nsec / 1000000, ##__VA_ARGS__); \
} while (0)

/* === Global state === */
static volatile bool g_running = true;  /* set false on SIGINT/SIGTERM */

/* uinput FDs */
static int g_ui_kbd_fd = -1;
static int g_ui_mouse_fd = -1;

/* socket FD */
static int g_sock_fd = -1;

/* === Signal handler === */
static void handle_signal(int sig) {
    (void)sig;
    g_running = false;
}

/* === Socket helpers === */

static int create_socket(const char *host, uint16_t port) {
    struct addrinfo hints, *res, *rp;
    char port_str[16];
    int fd = -1;

    snprintf(port_str, sizeof(port_str), "%u", port);
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    int ret = getaddrinfo(host, port_str, &hints, &res);
    if (ret != 0) {
        LOG_ERR("getaddrinfo(%s): %s", host, gai_strerror(ret));
        return -1;
    }

    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;

        struct timeval tv = { 10, 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0)
            break;  /* success */
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);

    if (fd < 0)
        LOG_ERR("Could not connect to %s:%u", host, port);
    return fd;
}

static bool sock_read(void *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = read(g_sock_fd, (uint8_t *)buf + total, len - total);
        if (n <= 0) {
            if (n == 0) return false;  /* EOF */
            if (errno == EINTR) continue;
            return false;
        }
        total += (size_t)n;
    }
    return true;
}

static bool sock_write(const void *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = write(g_sock_fd, (const uint8_t *)buf + total, len - total);
        if (n <= 0) {
            if (errno == EINTR) continue;
            return false;
        }
        total += (size_t)n;
    }
    return true;
}

/* Read one Barrier protocol message: 4-byte big-endian length + payload.
 * Returns length of payload, or -1 on failure. */
static ssize_t read_msg(uint8_t *buf, size_t buf_size) {
    uint32_t net_len;
    if (!sock_read(&net_len, 4)) return -1;
    uint32_t len = ntohl(net_len);
    if (len == 0 || len > buf_size) {
        LOG_ERR("Invalid message length: %u", len);
        return -1;
    }
    if (!sock_read(buf, len)) return -1;
    return (ssize_t)len;
}

static bool send_msg(const void *data, size_t len) {
    uint32_t net_len = htonl((uint32_t)len);
    if (!sock_write(&net_len, 4)) return false;
    return sock_write(data, len);
}

/* === uinput helpers === */

static int uinput_create_device(const char *name,
                                uint16_t *ev_types, size_t n_ev_types,
                                uint16_t *key_codes, size_t n_keys,
                                uint16_t *rel_codes, size_t n_rels,
                                uint16_t *abs_codes, size_t n_abs,
                                struct uinput_abs_setup *abs_setups, size_t n_abs_setups) {
    int fd = open("/dev/uinput", O_WRONLY | O_NONBLOCK);
    if (fd < 0) {
        LOG_ERR("Cannot open /dev/uinput: %s", strerror(errno));
        return -1;
    }

    /* Enable event types */
    for (size_t i = 0; i < n_ev_types; i++) {
        if (ioctl(fd, UI_SET_EVBIT, ev_types[i]) < 0) {
            LOG_ERR("UI_SET_EVBIT %d: %s", ev_types[i], strerror(errno));
            goto fail;
        }
    }

    /* Enable key codes (for EV_KEY) */
    for (size_t i = 0; i < n_keys; i++) {
        if (ioctl(fd, UI_SET_KEYBIT, key_codes[i]) < 0) {
            LOG_ERR("UI_SET_KEYBIT %d: %s", key_codes[i], strerror(errno));
            goto fail;
        }
    }

    /* Enable relative axes (for EV_REL) */
    for (size_t i = 0; i < n_rels; i++) {
        if (ioctl(fd, UI_SET_RELBIT, rel_codes[i]) < 0) {
            LOG_ERR("UI_SET_RELBIT %d: %s", rel_codes[i], strerror(errno));
            goto fail;
        }
    }

    /* Enable absolute axes (for EV_ABS) */
    for (size_t i = 0; i < n_abs; i++) {
        if (ioctl(fd, UI_SET_ABSBIT, abs_codes[i]) < 0) {
            LOG_ERR("UI_SET_ABSBIT %d: %s", abs_codes[i], strerror(errno));
            goto fail;
        }
    }

    struct uinput_setup usetup;
    memset(&usetup, 0, sizeof(usetup));
    strncpy(usetup.name, name, sizeof(usetup.name) - 1);
    usetup.id.bustype = BUS_USB;
    usetup.id.vendor  = 0x1234;
    usetup.id.product = 0x5678;
    usetup.id.version = 1;
    if (ioctl(fd, UI_DEV_SETUP, &usetup) < 0) {
        LOG_ERR("UI_DEV_SETUP: %s", strerror(errno));
        goto fail;
    }

    /* Set up absolute axis properties */
    for (size_t i = 0; i < n_abs_setups; i++) {
        if (ioctl(fd, UI_ABS_SETUP, &abs_setups[i]) < 0) {
            LOG_ERR("UI_ABS_SETUP: %s", strerror(errno));
            goto fail;
        }
    }

    if (ioctl(fd, UI_DEV_CREATE) < 0) {
        LOG_ERR("UI_DEV_CREATE: %s", strerror(errno));
        goto fail;
    }

    return fd;

fail:
    close(fd);
    return -1;
}

static bool uinput_write_event(int fd, uint16_t type, uint16_t code, int32_t value) {
    struct input_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.type  = type;
    ev.code  = code;
    ev.value = value;
    ev.time  = (struct timeval){0, 0};  /* kernel fills this */
    ssize_t ret = write(fd, &ev, sizeof(ev));
    if (ret < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
        LOG_ERR("uinput write (type=%d, code=%d): %s", type, code, strerror(errno));
        return false;
    }
    return true;
}

static bool uinput_syn(int fd) {
    return uinput_write_event(fd, EV_SYN, SYN_REPORT, 0);
}

static int uinput_create_keyboard(void) {
    uint16_t ev_types[] = { EV_KEY, EV_SYN };
    /* Enable all keys from 1 to 255 */
    uint16_t key_codes[256];
    size_t n_keys = 0;
    for (int i = 1; i <= 255; i++)
        key_codes[n_keys++] = (uint16_t)i;

    return uinput_create_device(
        "Deskflow Bridge Keyboard",
        ev_types, 2,
        key_codes, n_keys,
        NULL, 0,
        NULL, 0,
        NULL, 0
    );
}

static int uinput_create_mouse(void) {
    uint16_t ev_types[] = { EV_KEY, EV_REL, EV_SYN };
    uint16_t key_codes[] = { BTN_LEFT, BTN_RIGHT, BTN_MIDDLE, BTN_SIDE, BTN_EXTRA };
    uint16_t rel_codes[] = { REL_X, REL_Y, REL_WHEEL, REL_HWHEEL };

    return uinput_create_device(
        "Deskflow Bridge Mouse",
        ev_types, 3,
        key_codes, 5,
        rel_codes, 4,
        NULL, 0,
        NULL, 0
    );
}

static void uinput_close(int fd) {
    if (fd >= 0) {
        ioctl(fd, UI_DEV_DESTROY);
        close(fd);
    }
}

/* === Keysym → evdev mapping ===
 *
 * deskflow sends X11 keysyms.  Special keys (0xef00-0xefff) come with
 * 0x1000 subtracted; we add it back to get the standard X11 keysym.
 * Then we map X11 keysym → Linux input event code.
 */

/* Linear search through keysym table. */
typedef struct { uint32_t keysym; uint16_t evcode; } SymMap;

static const SymMap g_sym_map[] = {
    /* ASCII printable (lowercase) */
    { 0x0020, KEY_SPACE },
    { 0x0027, KEY_APOSTROPHE },
    { 0x002c, KEY_COMMA },
    { 0x002d, KEY_MINUS },
    { 0x002e, KEY_DOT },
    { 0x002f, KEY_SLASH },
    { 0x0030, KEY_0 }, { 0x0031, KEY_1 }, { 0x0032, KEY_2 }, { 0x0033, KEY_3 },
    { 0x0034, KEY_4 }, { 0x0035, KEY_5 }, { 0x0036, KEY_6 }, { 0x0037, KEY_7 },
    { 0x0038, KEY_8 }, { 0x0039, KEY_9 },
    { 0x003b, KEY_SEMICOLON },
    { 0x003d, KEY_EQUAL },
    { 0x005b, KEY_LEFTBRACE },
    { 0x005c, KEY_BACKSLASH },
    { 0x005d, KEY_RIGHTBRACE },
    { 0x0060, KEY_GRAVE },
    /* Lowercase a-z */
    { 0x0061, KEY_A }, { 0x0062, KEY_B }, { 0x0063, KEY_C }, { 0x0064, KEY_D },
    { 0x0065, KEY_E }, { 0x0066, KEY_F }, { 0x0067, KEY_G }, { 0x0068, KEY_H },
    { 0x0069, KEY_I }, { 0x006a, KEY_J }, { 0x006b, KEY_K }, { 0x006c, KEY_L },
    { 0x006d, KEY_M }, { 0x006e, KEY_N }, { 0x006f, KEY_O }, { 0x0070, KEY_P },
    { 0x0071, KEY_Q }, { 0x0072, KEY_R }, { 0x0073, KEY_S }, { 0x0074, KEY_T },
    { 0x0075, KEY_U }, { 0x0076, KEY_V }, { 0x0077, KEY_W }, { 0x0078, KEY_X },
    { 0x0079, KEY_Y }, { 0x007a, KEY_Z },
    /* Uppercase A-Z — same physical keys (shift state handled by server) */
    { 0x0041, KEY_A }, { 0x0042, KEY_B }, { 0x0043, KEY_C }, { 0x0044, KEY_D },
    { 0x0045, KEY_E }, { 0x0046, KEY_F }, { 0x0047, KEY_G }, { 0x0048, KEY_H },
    { 0x0049, KEY_I }, { 0x004a, KEY_J }, { 0x004b, KEY_K }, { 0x004c, KEY_L },
    { 0x004d, KEY_M }, { 0x004e, KEY_N }, { 0x004f, KEY_O }, { 0x0050, KEY_P },
    { 0x0051, KEY_Q }, { 0x0052, KEY_R }, { 0x0053, KEY_S }, { 0x0054, KEY_T },
    { 0x0055, KEY_U }, { 0x0056, KEY_V }, { 0x0057, KEY_W }, { 0x0058, KEY_X },
    { 0x0059, KEY_Y }, { 0x005a, KEY_Z },
    /* Shifted symbols — same physical keys */
    { 0x0021, KEY_1 }, { 0x0022, KEY_APOSTROPHE },
    { 0x0023, KEY_3 }, { 0x0024, KEY_4 }, { 0x0025, KEY_5 },
    { 0x0026, KEY_7 }, { 0x0028, KEY_9 }, { 0x0029, KEY_0 },
    { 0x002a, KEY_8 }, { 0x002b, KEY_EQUAL },
    { 0x003a, KEY_SEMICOLON },
    { 0x003c, KEY_COMMA }, { 0x003e, KEY_DOT }, { 0x003f, KEY_SLASH },
    { 0x0040, KEY_2 },
    { 0x005e, KEY_6 }, { 0x005f, KEY_MINUS },
    { 0x007b, KEY_LEFTBRACE }, { 0x007c, KEY_BACKSLASH },
    { 0x007d, KEY_RIGHTBRACE }, { 0x007e, KEY_GRAVE },
    /* Control codes (0x01-0x1a = Ctrl+A through Ctrl+Z) */
    { 0x0001, KEY_A }, { 0x0002, KEY_B }, { 0x0003, KEY_C }, { 0x0004, KEY_D },
    { 0x0005, KEY_E }, { 0x0006, KEY_F }, { 0x0007, KEY_G }, { 0x0008, KEY_H },
    { 0x0009, KEY_I }, { 0x000a, KEY_J }, { 0x000b, KEY_K }, { 0x000c, KEY_L },
    { 0x000d, KEY_M }, { 0x000e, KEY_N }, { 0x000f, KEY_O }, { 0x0010, KEY_P },
    { 0x0011, KEY_Q }, { 0x0012, KEY_R }, { 0x0013, KEY_S }, { 0x0014, KEY_T },
    { 0x0015, KEY_U }, { 0x0016, KEY_V }, { 0x0017, KEY_W }, { 0x0018, KEY_X },
    { 0x0019, KEY_Y }, { 0x001a, KEY_Z },
    /* X11 special keysyms (0xff00+) */
    { 0xff08, KEY_BACKSPACE },
    { 0xff09, KEY_TAB },
    { 0xff0d, KEY_ENTER },
    { 0xff13, KEY_PAUSE },
    { 0xff14, KEY_SCROLLLOCK },
    { 0xff1b, KEY_ESC },
    { 0xff50, KEY_HOME },
    { 0xff51, KEY_LEFT },
    { 0xff52, KEY_UP },
    { 0xff53, KEY_RIGHT },
    { 0xff54, KEY_DOWN },
    { 0xff55, KEY_PAGEUP },
    { 0xff56, KEY_PAGEDOWN },
    { 0xff57, KEY_END },
    { 0xff61, KEY_SYSRQ },
    { 0xff63, KEY_INSERT },
    { 0xff67, KEY_MENU },
    { 0xff7f, KEY_NUMLOCK },
    { 0xff8d, KEY_KPENTER },
    { 0xffaa, KEY_KPASTERISK },
    { 0xffab, KEY_KPPLUS },
    { 0xffad, KEY_KPMINUS },
    { 0xffae, KEY_KPDOT },
    { 0xffaf, KEY_KPSLASH },
    { 0xffb0, KEY_0 }, { 0xffb1, KEY_1 }, { 0xffb2, KEY_2 }, { 0xffb3, KEY_3 },
    { 0xffb4, KEY_4 }, { 0xffb5, KEY_5 }, { 0xffb6, KEY_6 }, { 0xffb7, KEY_7 },
    { 0xffb8, KEY_8 }, { 0xffb9, KEY_9 },
    { 0xffbe, KEY_F1  }, { 0xffbf, KEY_F2  },
    { 0xffc0, KEY_F3  }, { 0xffc1, KEY_F4  },
    { 0xffc2, KEY_F5  }, { 0xffc3, KEY_F6  },
    { 0xffc4, KEY_F7  }, { 0xffc5, KEY_F8  },
    { 0xffc6, KEY_F9  }, { 0xffc7, KEY_F10 },
    { 0xffc8, KEY_F11 }, { 0xffc9, KEY_F12 },
    { 0xffe1, KEY_LEFTSHIFT },
    { 0xffe2, KEY_RIGHTSHIFT },
    { 0xffe3, KEY_LEFTCTRL },
    { 0xffe4, KEY_RIGHTCTRL },
    { 0xffe5, KEY_CAPSLOCK },
    { 0xffe9, KEY_LEFTALT },
    { 0xffea, KEY_RIGHTALT },
    { 0xffeb, KEY_LEFTMETA },
    { 0xffec, KEY_RIGHTMETA },
    { 0xffff, KEY_DELETE },
};
#define N_SYMS (sizeof(g_sym_map) / sizeof(g_sym_map[0]))

static uint16_t keysym_to_evdev(uint32_t keysym) {
    /* Deskflow subtracts 0x1000 from keysyms in 0xef00-0xefff range */
    if (keysym >= 0xef00 && keysym <= 0xefff)
        keysym += 0x1000;

    /* Linear search */
    for (size_t i = 0; i < N_SYMS; i++) {
        if (g_sym_map[i].keysym == keysym)
            return g_sym_map[i].evcode;
    }

    LOG_WARN("Unknown keysym: 0x%04x", keysym);
    return 0;
}

/* === Clipboard === */
static void clipboard_save(const uint8_t *data, size_t len) {
    /* Save to file */
    int fd = open(CLIPBOARD_FILE, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0) {
        ssize_t written = 0;
        while ((size_t)written < len) {
            ssize_t r = write(fd, (const uint8_t *)data + written, len - (size_t)written);
            if (r < 0) break;
            written += r;
        }
        close(fd);
    }

    /* Also attempt to feed the X11 clipboard via xclip */
    if (len > 0 && len < 65536) {
        const char *display = getenv("DISPLAY");
        if (display && display[0]) {
            /* Write data to a temp file first */
            char tmpfile[64];
            snprintf(tmpfile, sizeof(tmpfile), "/tmp/deskflow-clip-%d-%u",
                     getpid(), (unsigned)(time(NULL) & 0xffff));
            int pfd = open(tmpfile, O_WRONLY | O_CREAT | O_TRUNC, 0600);
            if (pfd < 0) return;
            ssize_t written = 0;
            while ((size_t)written < len) {
                ssize_t r = write(pfd, (const uint8_t *)data + written, len - (size_t)written);
                if (r < 0) break;
                written += r;
            }
            close(pfd);

            /* Double-fork: middle child exits immediately, grandchild (xclip)
             * is inherited by init and cleaned up when it exits. */
            pid_t pid = fork();
            if (pid == 0) {
                /* First child: fork again, then exit */
                pid_t pid2 = fork();
                if (pid2 == 0) {
                    /* Grandchild: run xclip from temp file */
                    int in_fd = open(tmpfile, O_RDONLY);
                    if (in_fd >= 0) {
                        dup2(in_fd, STDIN_FILENO);
                        close(in_fd);
                    }
                    int devnull = open("/dev/null", O_WRONLY);
                    if (devnull >= 0) {
                        dup2(devnull, STDOUT_FILENO);
                        dup2(devnull, STDERR_FILENO);
                        close(devnull);
                    }
                    execlp("xclip", "xclip", "-selection", "clipboard", "-i", NULL);
                    _exit(1);
                }
                if (pid2 > 0) {
                    /* Let grandchild initialize before cleaning temp file */
                    usleep(50000);  /* 50ms should be plenty */
                    unlink(tmpfile);
                }
                _exit(0);
            }
            if (pid > 0) {
                waitpid(pid, NULL, 0);  /* Wait for first child (exits immediately) */
            }
        }
    }
}

/* Mouse absolute position tracking (for DMMV → relative conversion) */
static int g_last_mouse_x = -1;
static int g_last_mouse_y = -1;

/* Clipboard monitoring: hash of last client-side clipboard content sent to server */
static uint32_t g_last_clip_hash = 0;
static int g_clip_poll_count = 0;
#define CLIP_POLL_INTERVAL 3  /* Check clipboard every N poll timeouts */

/* Pending clipboard data to send to server (when DCPR received) */
static uint8_t g_pending_clip[65536];
static size_t g_pending_clip_len = 0;

/* Simple djb2 hash for clipboard content comparison */
static uint32_t hash_data(const uint8_t *data, size_t len) {
    uint32_t hash = 5381;
    for (size_t i = 0; i < len; i++)
        hash = ((hash << 5) + hash) + data[i];
    return hash;
}

/* Check local X11 clipboard — if changed, send DCPO (offer) to server */
static void check_local_clipboard(void) {
    const char *display = getenv("DISPLAY");
    if (!display || !display[0]) return;

    FILE *fp = popen("xclip -selection clipboard -o 2>/dev/null", "r");
    if (!fp) return;

    char buf[65536];
    size_t len = 0;
    int ch;
    while ((ch = fgetc(fp)) != EOF && len < sizeof(buf) - 1)
        buf[len++] = (char)ch;
    buf[len] = '\0';
    int exit_code = pclose(fp);

    if (exit_code != 0 || len == 0) return;

    uint32_t new_hash = hash_data((uint8_t *)buf, len);
    if (new_hash == g_last_clip_hash) return;

    g_last_clip_hash = new_hash;

    /* Save pending clipboard data */
    memcpy(g_pending_clip, buf, len);
    g_pending_clip_len = len;

    /* Step 1: Send DCPO (clipboard offer) to initiate handshake */
    uint8_t dcpo[6] = { 'D','C','P','O', 0x00, 0x00 };
    send_msg(dcpo, 6);

    /* Step 2: Also send DCLP with standard marshalled format */
    uint8_t dclp[65536];
    size_t off = 0;
    memcpy(dclp + off, "DCLP", 4); off += 4;
    uint32_t count = htonl(1);
    memcpy(dclp + off, &count, 4); off += 4;
    uint32_t fmt = htonl(0);
    memcpy(dclp + off, &fmt, 4); off += 4;
    uint32_t dlen = htonl((uint32_t)len);
    memcpy(dclp + off, &dlen, 4); off += 4;
    memcpy(dclp + off, buf, len); off += len;

    send_msg(dclp, off);
    size_t show = len < 60 ? len : 60;
    LOG_INFO("Sent DCPO+DCLP to server (%zu bytes): %.*s", len, (int)show, buf);
}

/* === Event handlers === */

static void handle_key(uint32_t keysym, bool down) {
    uint16_t evcode = keysym_to_evdev(keysym);
    if (evcode == 0) return;
    char c = (keysym >= 32 && keysym < 127) ? (char)keysym : '?';
    LOG_INFO("Key: sym=0x%04x ('%c') → evdev=%d %s",
             keysym, c, evcode, down ? "down" : "up");
    uinput_write_event(g_ui_kbd_fd, EV_KEY, evcode, down ? 1 : 0);
    uinput_syn(g_ui_kbd_fd);
}

static void handle_mouse_move(int16_t dx, int16_t dy) {
    if (dx) uinput_write_event(g_ui_mouse_fd, EV_REL, REL_X, dx);
    if (dy) uinput_write_event(g_ui_mouse_fd, EV_REL, REL_Y, dy);
    if (dx || dy) uinput_syn(g_ui_mouse_fd);
}

static void handle_mouse_button(uint16_t btn, bool down) {
    static const uint16_t btn_map[] = {
        [1] = BTN_LEFT,
        [2] = BTN_MIDDLE,
        [3] = BTN_RIGHT,
        [4] = BTN_SIDE,
        [5] = BTN_EXTRA,
    };
    uint16_t linux_btn = (btn < sizeof(btn_map)/sizeof(btn_map[0])) ? btn_map[btn] : BTN_LEFT;
    if (linux_btn == 0) linux_btn = BTN_LEFT;
    uinput_write_event(g_ui_mouse_fd, EV_KEY, linux_btn, down ? 1 : 0);
    uinput_syn(g_ui_mouse_fd);
}

static void handle_mouse_wheel(int16_t dx, int16_t dy) {
    if (dx) uinput_write_event(g_ui_mouse_fd, EV_REL, REL_HWHEEL, dx);
    if (dy) uinput_write_event(g_ui_mouse_fd, EV_REL, REL_WHEEL, dy);
    if (dx || dy) uinput_syn(g_ui_mouse_fd);
}

/* === Handshake / Event processing === */

static bool send_hello(void) {
    /* Format: "Barrier\0" (8 bytes) + version (3 bytes) + screen_name_len(4) + screen_name */
    const char *screen = getenv("SCREEN_NAME");
    if (!screen) screen = DEFAULT_SCREEN;
    size_t slen = strlen(screen);

    uint8_t buf[64];
    size_t off = 0;
    memcpy(buf + off, "Barrier\0", 8); off += 8;
    buf[off++] = 1;
    buf[off++] = 0;
    buf[off++] = 6;
    uint32_t nlen = htonl((uint32_t)slen);
    memcpy(buf + off, &nlen, 4); off += 4;
    memcpy(buf + off, screen, slen); off += slen;

    LOG_INFO("Sending hello (%zu bytes)", off);
    return send_msg(buf, off);
}

static void send_dinf(void) {
    uint8_t buf[20];
    memset(buf, 0, 4);              /* DINF bytes will overwrite */
    memcpy(buf, "DINF", 4);
    int16_t zero16 = 0;
    int16_t cx = htons((int16_t)(SCREEN_WIDTH / 2));
    int16_t cy = htons((int16_t)(SCREEN_HEIGHT / 2));
    uint16_t w = htons(SCREEN_WIDTH);
    uint16_t h = htons(SCREEN_HEIGHT);
    uint16_t zero_u16 = 0;
    memcpy(buf + 4,  &zero16, 2);
    memcpy(buf + 6,  &zero16, 2);
    memcpy(buf + 8,  &w, 2);
    memcpy(buf + 10, &h, 2);
    memcpy(buf + 12, &zero_u16, 2);
    memcpy(buf + 14, &cx, 2);
    memcpy(buf + 16, &cy, 2);
    send_msg(buf, 18);
    LOG_INFO("Sent screen info: %dx%d", SCREEN_WIDTH, SCREEN_HEIGHT);
}

static bool handshake(void) {
    uint8_t msg[MAX_MSG_SIZE];

    /* Read server hello */
    ssize_t len = read_msg(msg, sizeof(msg));
    if (len < 0) return false;
    LOG_INFO("Server hello received (%zd bytes)", len);

    /* Send client hello */
    if (!send_hello()) return false;

    /* Process handshake messages */
    while (g_running) {
        len = read_msg(msg, sizeof(msg));
        if (len < 0) return false;
        if (len < 4) continue;

        const char *mtype = (const char *)msg;

        if (memcmp(mtype, "QINF", 4) == 0) {
            send_dinf();
        } else if (memcmp(mtype, "CIAK", 4) == 0) {
            LOG_INFO("Got info acknowledgment");
        } else if (memcmp(mtype, "CROP", 4) == 0) {
            LOG_INFO("Got reset options");
        } else if (memcmp(mtype, "DSOP", 4) == 0) {
            LOG_INFO("Got set options — handshake done");
            return true;
        } else if (memcmp(mtype, "CINN", 4) == 0) {
            LOG_INFO("Entered screen during handshake");
            return true;
        } else if (memcmp(mtype, "CALV", 4) == 0) {
            /* Keep-alive during handshake — ignore */
        } else {
            LOG_INFO("Unknown handshake msg: %.4s", mtype);
        }
    }
    return false;
}

static void event_loop(void) {
    uint8_t msg[MAX_MSG_SIZE];
    LOG_INFO("Event loop started");

    while (g_running) {
        /* Use poll() with timeout so we can check g_running */
        struct pollfd pfd = { .fd = g_sock_fd, .events = POLLIN };
        int ret = poll(&pfd, 1, SOCKET_TIMEOUT_MS);
        if (ret == 0) {
            /* Timeout — check clipboard periodically */
            g_clip_poll_count++;
            if (g_clip_poll_count >= CLIP_POLL_INTERVAL) {
                g_clip_poll_count = 0;
                check_local_clipboard();
            }
            continue;
        }
        if (ret < 0) {
            if (errno == EINTR) continue;
            LOG_WARN("poll() error: %s", strerror(errno));
            break;
        }
        if (!(pfd.revents & POLLIN)) continue;

        ssize_t len = read_msg(msg, sizeof(msg));
        if (len < 0) {
            LOG_WARN("Connection lost");
            break;
        }
        if (len < 4) continue;

        const char *mtype = (const char *)msg;

        if (memcmp(mtype, "CALV", 4) == 0) {
            /* Keep-alive: respond with CALV */
            send_msg("CALV", 4);
            continue;
        }

        if (memcmp(mtype, "CACK", 4) == 0) continue;  /* keep-alive ack */

        if (memcmp(mtype, "DKDN", 4) == 0) {
            /* Key down: DKDN(4) + key_id(2) + mask(2) + btn(2) = 10 */
            if (len >= 6) {
                uint16_t key_id = (uint16_t)((msg[4] << 8) | msg[5]);
                handle_key(key_id, true);
            }
        } else if (memcmp(mtype, "DKUP", 4) == 0) {
            /* Key up */
            if (len >= 6) {
                uint16_t key_id = (uint16_t)((msg[4] << 8) | msg[5]);
                handle_key(key_id, false);
            }
        } else if (memcmp(mtype, "DMRM", 4) == 0) {
            /* Mouse move relative: DMRM(4) + dx(2) + dy(2) */
            if (len >= 8) {
                int16_t dx = (int16_t)((msg[4] << 8) | msg[5]);
                int16_t dy = (int16_t)((msg[6] << 8) | msg[7]);
                handle_mouse_move(dx, dy);
            }
        } else if (memcmp(mtype, "DMMV", 4) == 0) {
            /* Mouse move absolute: DMMV(4) + x(2) + y(2) = 8 bytes
             * Convert to relative movement by tracking last position. */
            if (len >= 8) {
                int16_t abs_x = (int16_t)((msg[4] << 8) | msg[5]);
                int16_t abs_y = (int16_t)((msg[6] << 8) | msg[7]);
                if (g_last_mouse_x >= 0 && g_last_mouse_y >= 0) {
                    int16_t dx = abs_x - g_last_mouse_x;
                    int16_t dy = abs_y - g_last_mouse_y;
                    handle_mouse_move(dx, dy);
                } else {
                    LOG_INFO("Mouse: initial position x=%d y=%d", abs_x, abs_y);
                }
                g_last_mouse_x = abs_x;
                g_last_mouse_y = abs_y;
            }
        } else if (memcmp(mtype, "DMBT", 4) == 0) {
            /* Mouse button: DMBT(4) + btn(2) + down(2) */
            if (len >= 8) {
                uint16_t btn = (uint16_t)((msg[4] << 8) | msg[5]);
                uint16_t down = (uint16_t)((msg[6] << 8) | msg[7]);
                handle_mouse_button(btn, down != 0);
            }
        } else if (memcmp(mtype, "DMWM", 4) == 0) {
            /* Mouse wheel: DMWM(4) + dx(2) + dy(2) */
            if (len >= 8) {
                int16_t dx = (int16_t)((msg[4] << 8) | msg[5]);
                int16_t dy = (int16_t)((msg[6] << 8) | msg[7]);
                handle_mouse_wheel(dx, dy);
            }
        } else if (memcmp(mtype, "DMDN", 4) == 0) {
            /* Mouse button down (1-byte button): DMDN(4) + button(1) */
            if (len >= 5)
                handle_mouse_button(msg[4], true);
        } else if (memcmp(mtype, "DMUP", 4) == 0) {
            if (len >= 5)
                handle_mouse_button(msg[4], false);
        } else if (memcmp(mtype, "CINN", 4) == 0) {
            LOG_INFO("Entered screen");
            g_last_mouse_x = -1;
            g_last_mouse_y = -1;
        } else if (memcmp(mtype, "COUT", 4) == 0) {
            LOG_INFO("Left screen");
            g_last_mouse_x = -1;
            g_last_mouse_y = -1;
        } else if (memcmp(mtype, "DSOP", 4) == 0 || memcmp(mtype, "CROP", 4) == 0) {
            /* Options — ignore */
        } else if (memcmp(mtype, "DCPN", 4) == 0) {
            /* Clipboard data: DCPN(4) + format_id(2) + data */
            if (len >= 6) {
                /* uint16_t fmt = (uint16_t)((msg[4] << 8) | msg[5]); */
                size_t dlen = (size_t)(len - 6);
                uint8_t *text = msg + 6;
                size_t show = dlen < 60 ? dlen : 60;
                LOG_INFO("Clipboard DCPN (%zu bytes): %.*s", dlen, (int)show, (const char *)text);
                clipboard_save(text, dlen);
                g_last_clip_hash = hash_data(text, dlen);
            }
        } else if (memcmp(mtype, "DCPO", 4) == 0) {
            /* Clipboard offer: DCPO(4) + format_id(2) + ... */
            if (len >= 6) {
                uint16_t fmt = (uint16_t)((msg[4] << 8) | msg[5]);
                /* Only request text format (0 = UTF-8 text) */
                if (fmt == 0) {
                    uint8_t resp[6] = { 'D','C','P','R', msg[4], msg[5] };
                    send_msg(resp, 6);
                    LOG_INFO("Clipboard offered (text), requesting data...");
                } else {
                    LOG_INFO("Clipboard offered (fmt=%d), ignoring", fmt);
                }
            }
        } else if (memcmp(mtype, "DCPR", 4) == 0) {
            /* Clipboard request from server — send our pending clipboard data */
            if (g_pending_clip_len > 0) {
                /* Send deskflow structured DCLP with pending clipboard data */
                uint8_t dclp[65536];
                size_t off = 0;
                /* Group ID (4 bytes, BE) */
                dclp[off++] = 0x00; dclp[off++] = 0x00;
                dclp[off++] = 0x00; dclp[off++] = 0x00;
                /* Format: 0x0002 = text */
                dclp[off++] = 0x00; dclp[off++] = 0x02;
                /* Sub-size: text_len + 16 */
                uint32_t sub_sz = (uint32_t)g_pending_clip_len + 16;
                dclp[off++] = (uint8_t)(sub_sz >> 24);
                dclp[off++] = (uint8_t)(sub_sz >> 16);
                dclp[off++] = (uint8_t)(sub_sz >> 8);
                dclp[off++] = (uint8_t)(sub_sz);
                /* Flags */
                dclp[off++] = 0x00; dclp[off++] = 0x00;
                dclp[off++] = 0x00; dclp[off++] = 0x01;
                dclp[off++] = 0x00; dclp[off++] = 0x00;
                dclp[off++] = 0x00; dclp[off++] = 0x00;
                /* Text length */
                uint32_t tlen = (uint32_t)(g_pending_clip_len);
                dclp[off++] = (uint8_t)(tlen >> 24);
                dclp[off++] = (uint8_t)(tlen >> 16);
                dclp[off++] = (uint8_t)(tlen >> 8);
                dclp[off++] = (uint8_t)(tlen);
                /* Text data */
                memcpy(dclp + off, g_pending_clip, g_pending_clip_len);
                off += g_pending_clip_len;

                if (send_msg(dclp, off)) {
                    size_t show = g_pending_clip_len < 60 ? g_pending_clip_len : 60;
                    LOG_INFO("Sent DCLP to server (%zu bytes): %.*s",
                             g_pending_clip_len, (int)show, g_pending_clip);
                }
            }
        } else if (memcmp(mtype, "DCLP", 4) == 0) {
            /* Deskflow clipboard: structured format
             *   [0-3]  group/set ID (4 bytes)
             *   [4-5]  format ID: 0x0001=meta, 0x0002=text, 0x0003=end
             *   format 0x0002: [6-9] size (4) [10-13] flags (4) [14-17] flags (4) [18-21] text_len (4) [22+] text
             */
            size_t dlen = (size_t)(len - 4);
            const uint8_t *data = msg + 4;
            if (dlen >= 6) {
                uint16_t fmt = (uint16_t)((data[4] << 8) | data[5]);
                if (fmt == 2 && dlen >= 22) {
                    uint32_t text_len = (uint32_t)((data[18] << 24) | (data[19] << 16) | (data[20] << 8) | data[21]);
                    if (text_len > dlen - 22) text_len = (uint32_t)(dlen - 22);
                    if (text_len > 0) {
                        size_t show = text_len < 80 ? text_len : 80;
                        LOG_INFO("Clipboard text (%u bytes): %.*s", text_len, (int)show, data + 22);
                        clipboard_save(data + 22, text_len);
                        /* Sync local clipboard hash so we don't resend it */
                        g_last_clip_hash = hash_data(data + 22, text_len);
                    }
                } else if (fmt == 1) {
                    /* Clipboard meta — skip */
                } else if (fmt == 3) {
                    /* End marker — ignore */
                } else {
                    LOG_INFO("Clipboard DCLP fmt=%d (%zu bytes)", fmt, dlen);
                }
            }
        } else if (memcmp(mtype, "CBYE", 4) == 0) {
            /* Clipboard bye */
        } else if (memcmp(mtype, "DACK", 4) == 0) {
            /* Keep-alive ack */
        } else if (memcmp(mtype, "QINF", 4) == 0) {
            send_dinf();
        } else {
            LOG_INFO("Unknown event: %.4s (%zd bytes)", mtype, len);
        }
    }
}

static void cleanup(void) {
    LOG_INFO("Cleaning up...");
    if (g_sock_fd >= 0) {
        close(g_sock_fd);
        g_sock_fd = -1;
    }
    uinput_close(g_ui_mouse_fd); g_ui_mouse_fd = -1;
    uinput_close(g_ui_kbd_fd);   g_ui_kbd_fd = -1;
}

/* === Main === */

static void run_loop(const char *host, uint16_t port) {
    while (g_running) {
        LOG_INFO("Connecting to %s:%u...", host, port);
        g_sock_fd = create_socket(host, port);
        if (g_sock_fd < 0) {
            LOG_ERR("Connection failed, retrying in %dms...", RECONNECT_DELAY_MS);
            usleep(RECONNECT_DELAY_MS * 1000);
            continue;
        }
        LOG_INFO("Connected to %s:%u", host, port);

        /* Create uinput devices */
        g_ui_kbd_fd = uinput_create_keyboard();
        g_ui_mouse_fd = uinput_create_mouse();
        if (g_ui_kbd_fd < 0 || g_ui_mouse_fd < 0) {
            LOG_ERR("Failed to create uinput devices");
            cleanup();
            return;
        }
        LOG_INFO("uinput devices created (keyboard + mouse)");

        /* Disable socket timeouts for blocking reads in handshake/event */
        struct timeval tv = { 0, 0 };
        setsockopt(g_sock_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        if (handshake()) {
            event_loop();
        } else {
            LOG_WARN("Handshake failed");
        }

        cleanup();
        if (g_running) {
            LOG_INFO("Reconnecting in %dms...", RECONNECT_DELAY_MS);
            usleep(RECONNECT_DELAY_MS * 1000);
        }
    }
}

int main(int argc, char *argv[]) {
    const char *host = getenv("DESKFLOW_SERVER");
    if (!host) host = argc > 1 ? argv[1] : DEFAULT_SERVER;

    uint16_t port = DEFAULT_PORT;
    const char *port_env = getenv("DESKFLOW_PORT");
    if (port_env) port = (uint16_t)atoi(port_env);
    else if (argc > 2) port = (uint16_t)atoi(argv[2]);

    /* Register signal handlers */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    LOG_INFO("Deskflow uinput bridge (C) starting");
    LOG_INFO("Target: %s:%u", host, port);

    run_loop(host, port);
    LOG_INFO("Bridge stopped");
    return 0;
}
