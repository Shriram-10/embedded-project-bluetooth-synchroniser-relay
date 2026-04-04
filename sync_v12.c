#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include <math.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <alsa/asoundlib.h>
#include <termios.h>
#include <fcntl.h>
#include <fftw3.h>

/* ==============================================================================
 * DSP: In-Band FDM Acoustic Calibration Constants
 * ============================================================================== */

#define PING_RECORD_MS 2500 
#define PING_WAKE_MS   500  /* 500ms hum to wake the amplifier */
#define PING_CHIRP_MS  150  /* 150ms distinct frequency sweep */

#define PING_RECORD_FRAMES ((RATE * PING_RECORD_MS) / 1000)
#define PING_WAKE_FRAMES   ((RATE * PING_WAKE_MS) / 1000)
#define PING_CHIRP_FRAMES  ((RATE * PING_CHIRP_MS) / 1000)
#define PING_TOTAL_FRAMES  (PING_WAKE_FRAMES + PING_CHIRP_FRAMES)
#define FFT_SIZE           131072 

typedef struct {
    snd_pcm_t *mic;
    int16_t *buf;
    size_t frames;
    int channels; 
} MicArgs;

static void *mic_record_thread(void *arg) {
    MicArgs *a = (MicArgs *)arg;
    size_t read_frames = 0;
    while (read_frames < a->frames) {
        snd_pcm_sframes_t n = snd_pcm_readi(a->mic, a->buf + (read_frames * a->channels), a->frames - read_frames);
        if (n < 0) { snd_pcm_recover(a->mic, n, 0); usleep(1000); } 
        else { read_frames += n; }
    }
    return NULL;
}

/* ==============================================================================
 * Live Keyboard Input Handling
 * ============================================================================== */

static struct termios orig_termios;
static int tty_fd = -1;

/*
 * disable_raw_mode
 * Restores the terminal to its original state before the program exits.
 */
static void disable_raw_mode() {
    if (tty_fd != -1) {
        tcsetattr(tty_fd, TCSANOW, &orig_termios);
        close(tty_fd);
    }
}

/*
 * enable_raw_mode
 * Configures the terminal to capture keystrokes instantly without waiting for 
 * the 'Enter' key, and sets it to non-blocking mode for the UI loop.
 * It opens /dev/tty directly to bypass stdin, which is occupied by audio piping.
 */
static void enable_raw_mode() {
    /* Open the terminal explicitly, ignoring piped stdin */
    tty_fd = open("/dev/tty", O_RDWR);
    if (tty_fd == -1) return; 

    tcgetattr(tty_fd, &orig_termios);
    atexit(disable_raw_mode);
    
    struct termios raw = orig_termios;
    raw.c_lflag &= ~(ECHO | ICANON); 
    
    /* CRITICAL FIX: Force terminal to preserve output post-processing and carriage returns 
       Even if ALSA or a UNIX pipe tries to strip it away. */
    raw.c_oflag |= (OPOST | ONLCR);  
    
    tcsetattr(tty_fd, TCSANOW, &raw);

    /* Set tty to non-blocking */
    int flags = fcntl(tty_fd, F_GETFL, 0);
    fcntl(tty_fd, F_SETFL, flags | O_NONBLOCK);
}

/* ==============================================================================
 * Configuration & Constants
 * ============================================================================== */

/* Audio Format Constants */
#define RATE              48000                 /* Sampling rate in Hz */
#define CHANNELS          2                     /* Stereo audio */
#define FORMAT            SND_PCM_FORMAT_S16_LE /* 16-bit little-endian PCM */
#define BYTES_PER_FRAME   (CHANNELS * 2)        /* 4 bytes per frame (2 channels * 2 bytes) */

/* Buffer & Period Sizing */
#define PERIOD_FRAMES     1024                  /* Audio chunk size sent to ALSA (~21.3ms at 48kHz) */
#define PERIOD_BYTES      (PERIOD_FRAMES * BYTES_PER_FRAME)
#define BUFFER_PERIODS    8                     /* ALSA hardware buffer depth (8 periods) */

/* Central Ring Buffer (Software) */
#define RING_FRAMES       (RATE * 2)            /* Holds exactly 2.0 seconds of audio */
#define RING_BYTES        (RING_FRAMES * BYTES_PER_FRAME)

/* Engine Limits & Tuning */
#define MAX_SPEAKERS      8                     /* Maximum concurrent Bluetooth streams */
#define CAL_PERIODS       80                    /* Number of silent periods to write during latency calibration */
#define CONVERGE_FRAMES   48                    /* Threshold to consider a speaker "Locked" */
#define WINDUP_FRAMES     4800                  /* PID Integral anti-windup clamp limit */
#define STEP_CLAMP_FRAMES 96                    /* Maximum allowed pointer jump per PID iteration */
#define DEFAULT_POLL_MS   20                    /* Default dashboard and PID update rate (20ms) */
#define DEFAULT_HR_MS     10                    /* Default headroom to add above the slowest speaker */
#define DEFAULT_TEL_PORT  9876                  /* Telemetry port (if network features are used later) */

/* ANSI Color Codes for Terminal UI */
#define R    "\033[0m"    /* Reset */
#define BOLD "\033[1m"    /* Bold */
#define GR   "\033[32m"   /* Green */
#define YL   "\033[33m"   /* Yellow */
#define RD   "\033[31m"   /* Red */
#define CY   "\033[36m"   /* Cyan */
#define DIM  "\033[2m"    /* Dim/Faded */
#define MG   "\033[35m"   /* Magenta */

/* ==============================================================================
 * Ring Buffer (Single Producer, Multi-Consumer)
 * ============================================================================== */

/*
 * RingBuf Struct
 * Acts as the central reservoir of audio. The reader thread fills it, 
 * and independent speaker threads pull from it at their own pace.
 */
typedef struct {
    uint8_t data[RING_BYTES];
    volatile size_t write_pos; /* Absolute frames written by producer since start */
    volatile bool eof;         /* End of file / stream flag */
} RingBuf;

static RingBuf RB;

/*
 * ring_write
 * Pushes raw PCM data into the circular buffer, wrapping around the edges.
 * Uses atomic addition to update the global write pointer safely.
 */
static void ring_write(const void *buf, size_t frames) {
    size_t pos = RB.write_pos % RING_FRAMES;
    size_t avail = RING_FRAMES - pos;
    size_t first = (frames < avail) ? frames : avail;
    
    memcpy(RB.data + pos * BYTES_PER_FRAME, buf, first * BYTES_PER_FRAME);
    if (frames > first) {
        memcpy(RB.data, (uint8_t*)buf + first * BYTES_PER_FRAME, (frames - first) * BYTES_PER_FRAME);
    }
    __sync_fetch_and_add(&RB.write_pos, frames);
}

/*
 * ring_read
 * Pulls audio from the buffer based on a specific speaker's read pointer.
 * Blocks (waits) safely if the consumer is trying to read faster than the producer.
 */
static bool ring_read(size_t *read_pos, void *buf, size_t frames) {
    while (true) {
        size_t avail = RB.write_pos - *read_pos;
        if (avail >= frames) break;
        if (RB.eof) return false;
        usleep(500); /* Wait for data */
    }
    
    size_t pos = *read_pos % RING_FRAMES;
    size_t space = RING_FRAMES - pos;
    size_t first = (frames < space) ? frames : space;
    
    memcpy(buf, RB.data + pos * BYTES_PER_FRAME, first * BYTES_PER_FRAME);
    if (frames > first) {
        memcpy((uint8_t*)buf + first * BYTES_PER_FRAME, RB.data, (frames - first) * BYTES_PER_FRAME);
    }
    *read_pos += frames;
    return true;
}

/* ==============================================================================
 * Core Data Structures
 * ============================================================================== */

/*
 * PID Struct
 * Maintains the state for the Proportional-Integral-Derivative controller 
 * that keeps each speaker's read pointer locked to the target distance.
 */
typedef struct {
    double target;
    double Kp, Ki, Kd;
    double integral;
    double prev_error;
    struct timespec last_t;
    bool ready;
} PID;

/*
 * Speaker Struct
 * Contains all hardware state, buffers, ALSA handles, and DSP data 
 * required to run an independent Bluetooth audio stream.
 */
typedef struct {
    char      addr[18];             /* Bluetooth MAC Address */
    char      name[32];             /* Friendly UI Name */
    char      dev[72];              /* ALSA Device String (bluealsa:...) */
    snd_pcm_t *pcm;                 /* ALSA Hardware Handle */
    float     gain;                 /* Digital volume multiplier */
    
    double    hw_offset_ms;         /* User-defined manual audio delay */
    size_t    delay_line_frames;    /* Frame equivalent of hw_offset_ms */
    uint8_t   *delay_line;          /* DSP circular buffer for hardware offset */
    size_t    delay_pos;            /* Current position in DSP delay line */

    pthread_mutex_t   lock;         /* Thread safety for dashboard reading */
    snd_pcm_sframes_t delay_frames; /* Current physical ALSA buffer depth */
    bool              timing_valid; /* False if buffering or dead */
    int               xruns;        /* Buffer underrun counter */
    size_t            ring_read_pos;/* Where this speaker is reading in RingBuf */

    PID    pid;                     /* Controller for this specific speaker */
    double floor_frames;            /* Minimum baseline latency of the BT chip */
    double rewind_accum;            /* Pending pointer jumps requested by PID */
    double correction;              /* Current PID output value */
    double error_frames;            /* Difference between actual and target distance */
    bool   converged;               /* True if within acceptable deadband */
    int    samples;                 /* Telemetry tick counter */

    volatile size_t instantaneous_dist; /* <--- Phase-locked distance */
    volatile bool active;           /* True if running, False if disconnected/dead */
    pthread_t write_thread;         /* The worker thread pushing ALSA data */

    /* IN-BAND FDM INJECTION VARIABLES */
    double *ping_sig;               
    size_t ping_len;                
    volatile size_t ping_pos;
} Speaker;

/*
 * Daemon Globals (D)
 * The central state object for the entire synchronization engine.
 */
static struct {
    Speaker spk[MAX_SPEAKERS];      /* Array of all possible speaker slots */
    int n;                          /* Highest active array index */
    double target_frames;           /* The universal depth all speakers must chase */
    double headroom_frames;         /* Safety buffer added above slowest speaker */
    int poll_ms;                    /* UI update speed */
    bool dry_run;                   /* If true, calculate PID but don't apply jumps */
    double Kp, Ki, Kd;              /* Global PID tunings */
    char src_dev[64];               /* ALSA capture device (if not using stdin) */
    char mic_dev[64];
    snd_pcm_t *src_pcm;             /* ALSA capture handle */
    volatile bool running;          /* Master kill switch */
    pthread_t pid_thread;           /* UI and math calculation thread */
    pthread_t reader_thread;        /* Audio ingest thread */
    int tel_port;
} D;

/* ==============================================================================
 * Dynamic Discovery & Hot-Plugging Globals
 * ============================================================================== */

#define MAX_DISCOVERED 16

/* Represents a device found during a background Bluetooth scan */
typedef struct {
    char mac[18];
    char name[64];
    bool is_connected;              /* True if OS knows it is alive in the room */
} DiscoveredDevice;

/* Payload sent to the Ghost Thread when a user clicks 'Add' */
typedef struct {
    char mac[18];
    char name[64];
} HotplugRequest;

static DiscoveredDevice found_devs[MAX_DISCOVERED];
static int found_count = 0;
static int ui_state = 0;            /* 0 = Dashboard view, 1 = Discovery menu view */
static double session_base_shift = 0.0; /* Tracks time removed during normalization */

/* Prevents the PID thread from crashing if the Speaker array resizes during hotplug */
static pthread_mutex_t engine_lock = PTHREAD_MUTEX_INITIALIZER;

/* ==============================================================================
 * DSP Helpers: Windowing & Interpolation
 * ============================================================================== */

static void apply_tukey_window(double *sig, int len, double alpha) {
    int taper_len = (int)(alpha * len / 2.0);
    for (int i = 0; i < taper_len; i++) {
        double w = 0.5 * (1.0 - cos(M_PI * i / taper_len));
        sig[i] *= w;
        sig[len - 1 - i] *= w;
    }
}

static double interpolate_peak(double *xcorr, int peak_idx, int max_len) {
    if (peak_idx <= 0 || peak_idx >= max_len - 1) return (double)peak_idx;
    double alpha = xcorr[peak_idx - 1];
    double beta  = xcorr[peak_idx];
    double gamma = xcorr[peak_idx + 1];
    double p = 0.5 * (alpha - gamma) / (alpha - 2.0 * beta + gamma);
    return (double)peak_idx + p;
}

/* ==============================================================================
 * ALSA Hardware Helpers
 * ============================================================================== */

/*
 * open_playback
 * Configures the ALSA hardware and software parameters for a specific Bluetooth 
 * device, establishing format, channels, rate, and buffer chunking logic.
 */
static int open_playback(snd_pcm_t **pcm, const char *dev) {
    int err = snd_pcm_open(pcm, dev, SND_PCM_STREAM_PLAYBACK, 0);
    if (err < 0) {
        fprintf(stderr, "[ERROR] open(%s): %s\n", dev, snd_strerror(err));
        return err;
    }
    
    snd_pcm_hw_params_t *hw; snd_pcm_hw_params_alloca(&hw);
    snd_pcm_hw_params_any(*pcm, hw);
    snd_pcm_hw_params_set_access(*pcm, hw, SND_PCM_ACCESS_RW_INTERLEAVED);
    snd_pcm_hw_params_set_format(*pcm, hw, FORMAT);
    snd_pcm_hw_params_set_channels(*pcm, hw, CHANNELS);
    
    unsigned int rate = RATE;
    snd_pcm_hw_params_set_rate_near(*pcm, hw, &rate, 0);
    
    snd_pcm_uframes_t period = PERIOD_FRAMES;
    snd_pcm_hw_params_set_period_size_near(*pcm, hw, &period, 0);
    
    snd_pcm_uframes_t buf = PERIOD_FRAMES * BUFFER_PERIODS;
    snd_pcm_hw_params_set_buffer_size_near(*pcm, hw, &buf);
    
    err = snd_pcm_hw_params(*pcm, hw);
    if (err < 0) {
        fprintf(stderr, "[ERROR] hw_params(%s): %s\n", dev, snd_strerror(err));
        return err;
    }
    
    snd_pcm_sw_params_t *sw; snd_pcm_sw_params_alloca(&sw);
    snd_pcm_sw_params_current(*pcm, sw);
    snd_pcm_sw_params_set_start_threshold(*pcm, sw, PERIOD_FRAMES * 2);
    snd_pcm_sw_params_set_avail_min(*pcm, sw, PERIOD_FRAMES);
    snd_pcm_sw_params(*pcm, sw);
    
    return 0;
}

/* ==============================================================================
 * Core Engine Threads
 * ============================================================================== */

static uint8_t read_tmp[PERIOD_BYTES];

/*
 * reader_thread_fn (The UDP Audio Producer)
 * Listens on port 9878 for incoming raw PCM audio packets from the Android phone.
 */
/*
 * reader_thread_fn (The TCP Audio Producer)
 * Listens on port 9878 for a flawless, in-order TCP audio stream from Android.
 */
static void *reader_thread_fn(void *arg) {
    (void)arg;
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in rx_addr = {0};
    rx_addr.sin_family = AF_INET;
    rx_addr.sin_port = htons(9878); 
    rx_addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(server_fd, (struct sockaddr *)&rx_addr, sizeof(rx_addr)) < 0) {
        fprintf(stderr, "[ERROR] Could not bind TCP port 9878.\n");
        return NULL;
    }
    listen(server_fd, 1);
    
    /* Make listening non-blocking so the engine can still quit cleanly via 'Q' */
    int flags = fcntl(server_fd, F_GETFL, 0);
    fcntl(server_fd, F_SETFL, flags | O_NONBLOCK);

    uint8_t tcp_buf[4096]; 

    while (D.running) {
        int client_fd = accept(server_fd, NULL, NULL);
        if (client_fd >= 0) {
            printf("\n[NETWORK] Android connected via TCP!\n");
            
            /* Give the socket a timeout so it detects if the phone abruptly disconnects */
            struct timeval tv;
            tv.tv_sec = 1;
            tv.tv_usec = 0;
            setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof tv);

            while (D.running) {
                /* MSG_WAITALL guarantees we get exactly 4096 bytes. 
                   This prevents the L/R stereo channels from getting swapped by network fragmentation. */
                int n = recv(client_fd, tcp_buf, sizeof(tcp_buf), MSG_WAITALL);
                
                if (n == sizeof(tcp_buf)) {
                    size_t slowest_read = RB.write_pos;
                    bool has_readers = false;
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        if (D.spk[i].active) {
                            if (D.spk[i].ring_read_pos < slowest_read) slowest_read = D.spk[i].ring_read_pos;
                            has_readers = true;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);

                    /* Safety Valve: Drop TCP packets if Android is flooding us */
                    if (has_readers) {
                        if (RB.write_pos - slowest_read > (size_t)(RATE * 1.5)) continue; 
                    }

                    ring_write(tcp_buf, n / BYTES_PER_FRAME);
                } else if (n <= 0) {
                    break; /* Client disconnected or timed out */
                }
            }
            close(client_fd);
            printf("\n[NETWORK] Android disconnected.\n");
        }
        usleep(100000); 
    }
    close(server_fd);
    RB.eof = true;
    return NULL;
}

#define CROSSFADE_FRAMES 512

/* Forward declaration for PID math */
static void pid_reset(PID *p);

static void *speaker_write_fn(void *arg) {
    Speaker *s = (Speaker *)arg;
    
    size_t target_dist = D.target_frames; 
    
    if (RB.write_pos > target_dist) {
        s->ring_read_pos = RB.write_pos - target_dist;
    } else {
        s->ring_read_pos = 0;
    }
    
    uint8_t local_buf[PERIOD_BYTES]; 
    int16_t crossfade_buffer[CROSSFADE_FRAMES * CHANNELS]; 

    while (D.running && s->active) {
        size_t current_dist = RB.write_pos - s->ring_read_pos;

        /* --- STEP 1: TRUE NETWORK JITTER BUFFER (STARVATION) --- */
        // If Wi-Fi lags and we have less than 1 chunk left, STOP.
        // Do not stretch the audio. Do not loop. Just pause and buffer.
        if (current_dist < PERIOD_FRAMES) {
            pthread_mutex_lock(&s->lock);
            s->timing_valid = false; // Triggers UI "BUFFERING..."
            pid_reset(&s->pid);
            pthread_mutex_unlock(&s->lock);

            snd_pcm_drop(s->pcm);    // Flush hardware safely
            snd_pcm_prepare(s->pcm);

            // Sleep until the network delivers a full target buffer of audio
            while (D.running && s->active && (RB.write_pos - s->ring_read_pos) < target_dist) {
                usleep(5000);
            }
            
            // Snap to perfect distance and restart
            s->ring_read_pos = RB.write_pos - target_dist;
            continue; 
        }

        /* --- STEP 2: CATASTROPHIC OVERFLOW SNAP --- */
        // Instantly eat the Android startup burst.
        // Notice we ONLY snap if the buffer has TOO MUCH audio.
        if (current_dist > (target_dist + (RATE / 20))) {
            pthread_mutex_lock(&s->lock);
            s->ring_read_pos = RB.write_pos - target_dist;
            s->rewind_accum = 0;
            pid_reset(&s->pid);
            pthread_mutex_unlock(&s->lock);
            usleep(2000); 
            continue; 
        }

        /* --- STEP 3: PID JUMP HANDLING --- */
        bool jumped = false;
        long applied_jump = 0;

        pthread_mutex_lock(&s->lock);
        long rw = (long)s->rewind_accum;
        s->rewind_accum = 0; 
        pthread_mutex_unlock(&s->lock);

        if (rw != 0) {
            long max_step = PERIOD_FRAMES / 2;
            if (rw > max_step) rw = max_step;
            if (rw < -max_step) rw = -max_step;

            if (rw > 0) { 
                s->ring_read_pos -= rw;
                applied_jump = -rw;
                jumped = true;
            } else {      
                long skip = -rw;
                if ((RB.write_pos - s->ring_read_pos) > (size_t)skip + target_dist) {
                    s->ring_read_pos += skip;
                    applied_jump = skip;
                    jumped = true;
                }
            }
        }

        if (jumped) {
             size_t pre_jump_pos = s->ring_read_pos - applied_jump;
             ring_read(&pre_jump_pos, crossfade_buffer, CROSSFADE_FRAMES);
        }

        s->instantaneous_dist = RB.write_pos - s->ring_read_pos;

        if (!ring_read(&s->ring_read_pos, local_buf, PERIOD_FRAMES)) break;

        /* --- STEP 4: DSP & WRITE --- */
        if (jumped) {
            int16_t *current_samples = (int16_t *)local_buf;
            for (int i = 0; i < CROSSFADE_FRAMES; i++) {
                float fade_in = (float)i / (float)CROSSFADE_FRAMES;
                float fade_out = 1.0f - fade_in;
                for (int ch = 0; ch < CHANNELS; ch++) {
                    int idx = (i * CHANNELS) + ch;
                    float old_val = crossfade_buffer[idx] * fade_out;
                    float new_val = current_samples[idx] * fade_in;
                    current_samples[idx] = (int16_t)(old_val + new_val);
                }
            }
        }

        if (s->gain != 1.0f) {
            int16_t *samples = (int16_t *)local_buf;
            for (int i = 0; i < PERIOD_FRAMES * CHANNELS; i++) {
                float val = samples[i] * s->gain;
                /* Hard clamp to prevent integer overflow distortion */
                if (val > 32767.0f) val = 32767.0f;
                if (val < -32768.0f) val = -32768.0f;
                samples[i] = (int16_t)val;
            }
        }

        if (s->delay_line != NULL && s->delay_line_frames > 0) {
            uint32_t *local_frames = (uint32_t *)local_buf;
            uint32_t *delay_frames = (uint32_t *)s->delay_line;
            for (int i = 0; i < PERIOD_FRAMES; i++) {
                uint32_t old_frame = delay_frames[s->delay_pos];
                delay_frames[s->delay_pos] = local_frames[i];
                local_frames[i] = old_frame;
                if (++s->delay_pos >= s->delay_line_frames) s->delay_pos = 0;
            }
        }

        snd_pcm_sframes_t n = snd_pcm_writei(s->pcm, local_buf, PERIOD_FRAMES);
        if (n < 0) {
            snd_pcm_recover(s->pcm, n, 1);
            pthread_mutex_lock(&s->lock);
            s->ring_read_pos = RB.write_pos - target_dist;
            pthread_mutex_unlock(&s->lock);
            continue; 
        }

        snd_pcm_sframes_t delay;
        if (snd_pcm_delay(s->pcm, &delay) == 0 && delay > 0) {
            pthread_mutex_lock(&s->lock);
            s->delay_frames = delay;
            s->timing_valid = true;
            pthread_mutex_unlock(&s->lock);
        }
    }
    return NULL;
}

/* ==============================================================================
 * Math & Calibration Tools
 * ============================================================================== */

/*
 * pid_reset
 * Zeroes out the PID variables when a speaker is resting in the deadband 
 * to prevent integral windup.
 */
static void pid_reset(PID *p) {
    p->integral = p->prev_error = 0.0;
    clock_gettime(CLOCK_MONOTONIC, &p->last_t);
    p->ready = false;
}

/*
 * pid_step
 * Executes standard Proportional-Integral-Derivative math to calculate 
 * the necessary pointer jump based on the distance error.
 */
static double pid_step(PID *p, double measured) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    double dt = (now.tv_sec - p->last_t.tv_sec) + (now.tv_nsec - p->last_t.tv_nsec) * 1e-9;
    p->last_t = now;

    double error = p->target - measured;
    if (!p->ready || dt <= 0.0) {
        p->prev_error = error;
        p->ready = true;
        return 0.0;
    }

    p->integral += error * dt;
    if (p->integral > WINDUP_FRAMES) p->integral = WINDUP_FRAMES;
    if (p->integral < -WINDUP_FRAMES) p->integral = -WINDUP_FRAMES;

    double d = (error - p->prev_error) / dt;
    p->prev_error = error;

    double raw = p->Kp*error + p->Ki*p->integral + p->Kd*d;
    if (raw > STEP_CLAMP_FRAMES) raw = STEP_CLAMP_FRAMES;
    if (raw < -STEP_CLAMP_FRAMES) raw = -STEP_CLAMP_FRAMES;
    return raw;
}

/*
 * calibrate_floor
 * Writes absolute silence into a fresh ALSA buffer to find the minimum physical
 * hardware delay floor of the Bluetooth stack before actual synchronization begins.
 */
static double calibrate_floor(Speaker *s) {
    static uint8_t sil[PERIOD_BYTES];
    double min_d = 1e9; 
    int count = 0;

    snd_pcm_prepare(s->pcm);
    for (int i = 0; i < CAL_PERIODS; i++) {
        snd_pcm_writei(s->pcm, sil, PERIOD_FRAMES);
        snd_pcm_sframes_t d;
        if (snd_pcm_delay(s->pcm, &d) == 0 && d > 0) {
            if (d < min_d) min_d = d;
            count++;
        }
        usleep(10000);
        printf("."); fflush(stdout);
    }
    snd_pcm_drain(s->pcm);
    snd_pcm_prepare(s->pcm);
    return count > 0 ? min_d : RATE * 0.115;
}

/* ==============================================================================
 * Bluetooth Hot-Plugging Subsystem
 * ============================================================================== */

/*
 * scan_bluetooth_devices
 * Two-pass discovery engine. First, finds devices currently awake and active in 
 * the OS. Second, finds all known paired devices that are powered down. Marks 
 * them ONLINE or OFFLINE for the dashboard UI.
 */
static void scan_bluetooth_devices() {
    found_count = 0;
    
    /* PASS 1: Find devices currently connected to the OS */
    FILE *fp = popen("bluetoothctl devices Connected", "r");
    if (fp) {
        char line[256];
        while (fgets(line, sizeof(line), fp) && found_count < MAX_DISCOVERED) {
            if (strncmp(line, "Device ", 7) == 0) {
                char *mac = line + 7;
                char *name = strchr(mac, ' ');
                if (name) {
                    *name = '\0'; name++; name[strcspn(name, "\r\n")] = 0;
                    
                    bool already_active = false;
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        /* Only hide it from scanner if actively playing in our array */
                        if (strcmp(D.spk[i].addr, mac) == 0 && D.spk[i].active) {
                            already_active = true; break;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);

                    if (!already_active && strlen(name) > 0) {
                        strncpy(found_devs[found_count].mac, mac, 17);
                        found_devs[found_count].mac[17] = '\0';
                        strncpy(found_devs[found_count].name, name, 63);
                        found_devs[found_count].is_connected = true;
                        found_count++;
                    }
                }
            }
        }
        pclose(fp);
    }

    /* PASS 2: Find all other paired (but offline) devices */
    fp = popen("bluetoothctl devices", "r");
    if (fp) {
        char line[256];
        while (fgets(line, sizeof(line), fp) && found_count < MAX_DISCOVERED) {
            if (strncmp(line, "Device ", 7) == 0) {
                char *mac = line + 7;
                char *name = strchr(mac, ' ');
                if (name) {
                    *name = '\0'; name++; name[strcspn(name, "\r\n")] = 0;
                    
                    bool skip = false;
                    
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        if (strcmp(D.spk[i].addr, mac) == 0 && D.spk[i].active) {
                            skip = true; break;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);
                    
                    /* Prevent duplicates from Pass 1 */
                    for (int i = 0; i < found_count; i++) {
                        if (strcmp(found_devs[i].mac, mac) == 0) {
                            skip = true; break;
                        }
                    }

                    if (!skip && strlen(name) > 0) {
                        strncpy(found_devs[found_count].mac, mac, 17);
                        found_devs[found_count].mac[17] = '\0';
                        strncpy(found_devs[found_count].name, name, 63);
                        found_devs[found_count].is_connected = false;
                        found_count++;
                    }
                }
            }
        }
        pclose(fp);
    }
}

/* ==============================================================================
 * Offset Caching Subsystem (Warm Start)
 * ============================================================================== */

#define CACHE_FILE "bluealsa_offsets.cache"

typedef struct {
    char mac[18];
    double offset;
} CachedOffset;

static CachedOffset offset_cache[MAX_SPEAKERS * 4];
static int cache_count = 0;

/*
 * load_cache
 * Reads historical speaker offsets from the local cache file into memory.
 */
static void load_cache() {
    FILE *f = fopen(CACHE_FILE, "r");
    if (!f) return;
    
    char mac[18]; 
    double off;
    cache_count = 0;
    
    while (fscanf(f, "%17s %lf", mac, &off) == 2 && cache_count < (MAX_SPEAKERS * 4)) {
        strcpy(offset_cache[cache_count].mac, mac);
        offset_cache[cache_count].offset = off;
        cache_count++;
    }
    fclose(f);
}

/*
 * get_cached_offset
 * Returns the saved hardware offset for a specific MAC address, or 0.0 if unknown.
 */
static double get_cached_offset(const char *mac) {
    for (int i = 0; i < cache_count; i++) {
        if (strcmp(offset_cache[i].mac, mac) == 0) return offset_cache[i].offset;
    }
    return 0.0;
}

/*
 * save_cache
 * Merges the currently active speaker offsets into the cache array, 
 * adding back the session base shift to preserve absolute universal timing,
 * and writes the database back to disk.
 */
static void save_cache() {
    pthread_mutex_lock(&engine_lock);
    for (int i = 0; i < D.n; i++) {
        if (strlen(D.spk[i].addr) > 0) {
            int found = -1;
            /* Calculate the absolute universal offset */
            double absolute_offset = D.spk[i].hw_offset_ms + session_base_shift;

            /* Update existing record */
            for (int j = 0; j < cache_count; j++) {
                if (strcmp(offset_cache[j].mac, D.spk[i].addr) == 0) { found = j; break; }
            }
            if (found != -1) {
                offset_cache[found].offset = absolute_offset;
            } 
            /* Create new record */
            else if (cache_count < (MAX_SPEAKERS * 4)) {
                strcpy(offset_cache[cache_count].mac, D.spk[i].addr);
                offset_cache[cache_count].offset = absolute_offset;
                cache_count++;
            }
        }
    }
    pthread_mutex_unlock(&engine_lock);

    FILE *f = fopen(CACHE_FILE, "w");
    if (!f) return;
    for (int i = 0; i < cache_count; i++) {
        fprintf(f, "%s %f\n", offset_cache[i].mac, offset_cache[i].offset);
    }
    fclose(f);
}

/*
 * clear_cache
 * Deletes the cache file from disk and violently zeroes out all currently 
 * active delays in the live audio engine.
 */
static void clear_cache() {
    unlink(CACHE_FILE); /* Delete file from OS */
    cache_count = 0;
    
    pthread_mutex_lock(&engine_lock);
    for (int i = 0; i < D.n; i++) {
        pthread_mutex_lock(&D.spk[i].lock);
        D.spk[i].hw_offset_ms = 0.0;
        D.spk[i].delay_line_frames = 0;
        pthread_mutex_unlock(&D.spk[i].lock);
    }
    pthread_mutex_unlock(&engine_lock);
}

/* ==============================================================================
 * Bluetooth Hot-Plugging Subsystem
 * ============================================================================== */

/*
 * hotplug_thread_fn (The "Ghost Thread")
 * Triggers when a user adds a device from the Scanner UI. It executes the 
 * Just-Works pairing protocol via system commands, waits for OS negotiation, 
 * tests and calibrates the ALSA hardware in the background, and dynamically 
 * injects the finished thread into the live running engine array.
 */
static void *hotplug_thread_fn(void *arg) {
    HotplugRequest *req = (HotplugRequest *)arg;
    char cmd[256];
    
    /* 0. THE "JUST WORKS" PAIRING PIPELINE */
    snprintf(cmd, sizeof(cmd), "bluetoothctl pair %s > /dev/null 2>&1", req->mac);
    system(cmd);
    usleep(500000); 

    snprintf(cmd, sizeof(cmd), "bluetoothctl trust %s > /dev/null 2>&1", req->mac);
    system(cmd);
    usleep(500000);

    snprintf(cmd, sizeof(cmd), "bluetoothctl connect %s > /dev/null 2>&1", req->mac);
    system(cmd);
    sleep(2); 

    /* 1. Setup temporary local speaker struct */
    Speaker temp_s;
    memset(&temp_s, 0, sizeof(Speaker));
    strncpy(temp_s.addr, req->mac, 17);
    snprintf(temp_s.dev, 72, "bluealsa:DEV=%s,PROFILE=a2dp", temp_s.addr);
    strncpy(temp_s.name, req->name, 31);
    temp_s.gain = 1.0f;
    
    /* 2. Open ALSA */
    if (open_playback(&temp_s.pcm, temp_s.dev) < 0) {
        free(req);
        return NULL; 
    }

    /* 3. Calibrate floor latency */
    temp_s.floor_frames = calibrate_floor(&temp_s);
    temp_s.pid.target = D.target_frames;
    temp_s.pid.Kp = D.Kp; temp_s.pid.Ki = D.Ki; temp_s.pid.Kd = D.Kd;
    pid_reset(&temp_s.pid);
    
    temp_s.active = true;

    /* 4. INJECT INTO ENGINE & APPLY UNIVERSAL TIMELINE */
    pthread_mutex_lock(&engine_lock); 
    int slot = -1;
    for (int i = 0; i < D.n; i++) {
        if (strcmp(D.spk[i].addr, temp_s.addr) == 0) { slot = i; break; }
    }
    
    if (slot == -1 && D.n < MAX_SPEAKERS) {
        slot = D.n;
        D.n++; 
    }

    if (slot != -1) {
        if (D.spk[slot].hw_offset_ms != 0.0) {
            temp_s.hw_offset_ms = D.spk[slot].hw_offset_ms; 
        } else {
            /* Pull from universal timeline, then adjust for the current live session */
            temp_s.hw_offset_ms = get_cached_offset(temp_s.addr) - session_base_shift;
        }

        /* DYNAMIC BASELINE SHIFT: If this new speaker is the fastest yet (negative offset) */
        if (temp_s.hw_offset_ms < 0) {
            double shift_amount = temp_s.hw_offset_ms;
            session_base_shift += shift_amount;
            
            /* Shift everyone else up to make room for the new fastest speaker */
            for (int i = 0; i < D.n; i++) {
                if (i != slot && D.spk[i].active) {
                    pthread_mutex_lock(&D.spk[i].lock);
                    D.spk[i].hw_offset_ms -= shift_amount; 
                    D.spk[i].delay_line_frames = (size_t)((D.spk[i].hw_offset_ms > 0 ? D.spk[i].hw_offset_ms : 0) / 1000.0 * RATE);
                    pthread_mutex_unlock(&D.spk[i].lock);
                }
            }
            temp_s.hw_offset_ms = 0.0; /* This new speaker becomes the 0 baseline */
        }
        
        /* Allocate DSP Delay Line based on cached/live offset */
        size_t max_delay_frames = (size_t)(2.0 * RATE); 
        temp_s.delay_line = calloc(max_delay_frames, BYTES_PER_FRAME);
        temp_s.delay_pos = 0;
        temp_s.delay_line_frames = (size_t)((temp_s.hw_offset_ms > 0 ? temp_s.hw_offset_ms : 0) / 1000.0 * RATE);
        pthread_mutex_init(&temp_s.lock, NULL);

        D.spk[slot] = temp_s; 
        
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_create(&D.spk[slot].write_thread, &attr, speaker_write_fn, &D.spk[slot]);
        pthread_attr_destroy(&attr);
    } else {
        snd_pcm_close(temp_s.pcm);
    }
    pthread_mutex_unlock(&engine_lock);
    
    free(req);
    return NULL;
}

/* ==============================================================================
 * Advanced DSP: Simultaneous FDM In-Band Calibration
 * ============================================================================== */

static void run_inband_calibration() {
    printf("\r\n  Preparing acoustically orthogonal FDM signatures...\r\n");

    /* 1. Generate unique frequency sweeps & warmup tones */
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        
        pthread_mutex_lock(&D.spk[i].lock);
        if (D.spk[i].ping_sig) free(D.spk[i].ping_sig);
        D.spk[i].ping_sig = calloc(PING_TOTAL_FRAMES, sizeof(double));
        D.spk[i].ping_len = PING_TOTAL_FRAMES;
        D.spk[i].ping_pos = PING_TOTAL_FRAMES; /* Keep it idle */
        
        /* A. Wakeup Hum: 150Hz at 5% volume for 500ms */
        for (int j = 0; j < PING_WAKE_FRAMES; j++) {
            double t = (double)j / RATE;
            D.spk[i].ping_sig[j] = sin(2.0 * M_PI * 150.0 * t) * 0.05;
        }

        /* B. Distinct FDM Sweep */
        double f0 = 1500.0 + (i * 3000.0); 
        double f1 = 3000.0 + (i * 3000.0);
        double T = (double)PING_CHIRP_FRAMES / RATE;
        
        for (int j = 0; j < PING_CHIRP_FRAMES; j++) {
            double t = (double)j / RATE;
            double phase = 2.0 * M_PI * f0 * T / log(f1/f0) * (pow(f1/f0, t/T) - 1.0);
            D.spk[i].ping_sig[PING_WAKE_FRAMES + j] = sin(phase);
        }
        
        apply_tukey_window(&D.spk[i].ping_sig[PING_WAKE_FRAMES], PING_CHIRP_FRAMES, 0.1); 
        pthread_mutex_unlock(&D.spk[i].lock);
    }

    /* 2. Open Microphone Stream */
    snd_pcm_t *mic_pcm = NULL;
    const char *active_mic = "unknown";
    const char *mic_devices[] = { strlen(D.mic_dev) > 0 ? D.mic_dev : "default", "pulse", "plughw:0,0", "hw:0,0" };
    
    for (int i = 0; i < 4; i++) {
        if (snd_pcm_open(&mic_pcm, mic_devices[i], SND_PCM_STREAM_CAPTURE, 0) == 0) {
            active_mic = mic_devices[i]; break;
        }
    }
    
    if (!mic_pcm) { fprintf(stderr, "\r\n[ERROR] Could not open a microphone.\r\n"); return; }

    snd_pcm_hw_params_t *hw; snd_pcm_hw_params_alloca(&hw);
    snd_pcm_hw_params_any(mic_pcm, hw);
    snd_pcm_hw_params_set_access(mic_pcm, hw, SND_PCM_ACCESS_RW_INTERLEAVED);
    snd_pcm_hw_params_set_format(mic_pcm, hw, SND_PCM_FORMAT_S16_LE);
    
    unsigned int mic_channels = 2; 
    if (snd_pcm_hw_params_set_channels_near(mic_pcm, hw, &mic_channels) < 0) {
         mic_channels = 1; snd_pcm_hw_params_set_channels_near(mic_pcm, hw, &mic_channels);
    }
    unsigned int rate = RATE;
    snd_pcm_hw_params_set_rate_near(mic_pcm, hw, &rate, 0);
    if (snd_pcm_hw_params(mic_pcm, hw) < 0) { snd_pcm_close(mic_pcm); return; }
    snd_pcm_prepare(mic_pcm);

    /* 3. SIMULTANEOUS INJECTION & RECORDING */
    printf("  Listening on %s...\r\n", active_mic);
    int16_t *raw_rec_buf = calloc(PING_RECORD_FRAMES * mic_channels, sizeof(int16_t));
    int16_t *rec_buf = calloc(PING_RECORD_FRAMES, sizeof(int16_t)); 
    double *rec_sig = calloc(PING_RECORD_FRAMES, sizeof(double));
    
    MicArgs m_args = { mic_pcm, raw_rec_buf, PING_RECORD_FRAMES, mic_channels };
    pthread_t m_thread;
    
    snd_pcm_start(mic_pcm);
    pthread_create(&m_thread, NULL, mic_record_thread, &m_args);

    usleep(200000); 

    /* TRIGGER ALL SPEAKERS EXACTLY AT THE SAME COMPUTATIONAL FRAME */
    pthread_mutex_lock(&engine_lock);
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].active) {
            pthread_mutex_lock(&D.spk[i].lock);
            D.spk[i].ping_pos = 0; 
            pthread_mutex_unlock(&D.spk[i].lock);
        }
    }
    pthread_mutex_unlock(&engine_lock);

    pthread_join(m_thread, NULL);
    snd_pcm_close(mic_pcm);

    /* Downmix & DC Offset Removal */
    double mean = 0, max_amp = 0;
    for (int i = 0; i < PING_RECORD_FRAMES; i++) {
        if (mic_channels == 2) rec_buf[i] = (raw_rec_buf[i * 2] / 2) + (raw_rec_buf[i * 2 + 1] / 2);
        else rec_buf[i] = raw_rec_buf[i];
        mean += (double)rec_buf[i] / 32768.0;
    }
    mean /= PING_RECORD_FRAMES;
    
    for (int i = 0; i < PING_RECORD_FRAMES; i++) {
        rec_sig[i] = ((double)rec_buf[i] / 32768.0) - mean;
        if (fabs(rec_sig[i]) > max_amp) max_amp = fabs(rec_sig[i]);
    }

    if (max_amp < 0.001) {
        fprintf(stderr, "\r\n[WARN] Mic flatlined. Peak amplitude: %.6f\r\n", max_amp);
        free(raw_rec_buf); free(rec_buf); free(rec_sig); return;
    }

    /* 4. FDM Cross-Correlation */
    printf("\r\n  Calculating exact FDM phase delta...\r\n");
    double exact_peaks[MAX_SPEAKERS] = {0};
    double min_peak = 1e9;
    
    fftw_complex *in_mic = fftw_alloc_complex(FFT_SIZE), *in_chirp = fftw_alloc_complex(FFT_SIZE);
    fftw_complex *out_mic = fftw_alloc_complex(FFT_SIZE), *out_chirp = fftw_alloc_complex(FFT_SIZE);
    fftw_complex *cross_f = fftw_alloc_complex(FFT_SIZE), *cross_t = fftw_alloc_complex(FFT_SIZE);
    double *mag_array = calloc(PING_RECORD_FRAMES, sizeof(double));

    memset(in_mic, 0, sizeof(fftw_complex)*FFT_SIZE);
    for(int i=0; i<PING_RECORD_FRAMES; i++) in_mic[i][0] = rec_sig[i];
    fftw_plan p1 = fftw_plan_dft_1d(FFT_SIZE, in_mic, out_mic, FFTW_FORWARD, FFTW_ESTIMATE);
    fftw_execute(p1);

    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;

        memset(in_chirp, 0, sizeof(fftw_complex)*FFT_SIZE);
        for(int j=0; j<PING_CHIRP_FRAMES; j++) {
            in_chirp[j][0] = D.spk[i].ping_sig[PING_WAKE_FRAMES + j]; 
        }
        
        fftw_plan p2 = fftw_plan_dft_1d(FFT_SIZE, in_chirp, out_chirp, FFTW_FORWARD, FFTW_ESTIMATE);
        fftw_plan p3 = fftw_plan_dft_1d(FFT_SIZE, cross_f, cross_t, FFTW_BACKWARD, FFTW_ESTIMATE);
        
        fftw_execute(p2);
        for (int j=0; j<FFT_SIZE; j++) {
            double r1=out_mic[j][0], i1=out_mic[j][1], r2=out_chirp[j][0], i2=-out_chirp[j][1]; 
            cross_f[j][0]=(r1*r2)-(i1*i2); cross_f[j][1]=(r1*i2)+(i1*r2);
        }
        fftw_execute(p3);

        double max_mag = 0; int peak_idx = 0;
        int search_start = PING_WAKE_FRAMES; 
        
        for (int j = search_start; j < PING_RECORD_FRAMES; j++) {
            double mag = sqrt(cross_t[j][0]*cross_t[j][0] + cross_t[j][1]*cross_t[j][1]);
            mag_array[j] = mag;
            if (mag > max_mag) { max_mag = mag; peak_idx = j; }
        }
        
        exact_peaks[i] = interpolate_peak(mag_array, peak_idx, PING_RECORD_FRAMES);
        if (exact_peaks[i] < min_peak) min_peak = exact_peaks[i];

        fftw_destroy_plan(p2); fftw_destroy_plan(p3);
    }

    /* 5. Apply the True Delays */
    pthread_mutex_lock(&engine_lock);
    session_base_shift = 0.0; 
    
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        
        double delta_samples = exact_peaks[i] - min_peak;
        double delta_ms = delta_samples / RATE * 1000.0;
        
        pthread_mutex_lock(&D.spk[i].lock);
        D.spk[i].hw_offset_ms = delta_ms;
        D.spk[i].delay_line_frames = (size_t)((delta_ms > 0 ? delta_ms : 0) / 1000.0 * RATE);
        pthread_mutex_unlock(&D.spk[i].lock);
        
        printf(CY "   -> %s aligned to +%.2f ms\r\n" R, D.spk[i].name, delta_ms);
    }
    pthread_mutex_unlock(&engine_lock);
    
    printf(GR "\r\n  Calibration Complete. Saving to cache...\r\n" R);

    fftw_destroy_plan(p1); 
    fftw_free(in_mic); fftw_free(in_chirp); fftw_free(out_mic); fftw_free(out_chirp);
    fftw_free(cross_f); fftw_free(cross_t); 
    free(raw_rec_buf); free(rec_buf); free(rec_sig); free(mag_array);
}

/* ==============================================================================
 * Local IPC Telemetry (The Sidecar Bridge)
 * ============================================================================== */

static void *telemetry_thread_fn(void *arg) {
    (void)arg;
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in rx_addr = {0}, tx_addr = {0};
    
    /* Listen for incoming commands from the Sidecar on port 9876 */
    rx_addr.sin_family = AF_INET;
    rx_addr.sin_port = htons(D.tel_port); 
    rx_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    bind(sock, (struct sockaddr *)&rx_addr, sizeof(rx_addr));
    fcntl(sock, F_SETFL, O_NONBLOCK);

    /* Broadcast JSON state to the Sidecar on port 9877 */
    tx_addr.sin_family = AF_INET;
    tx_addr.sin_port = htons(D.tel_port + 1); 
    tx_addr.sin_addr.s_addr = inet_addr("127.0.0.1");

    char buf[2048];
    while (D.running) {
        /* --- 1. RECEIVE COMMANDS --- */
        int n = recvfrom(sock, buf, sizeof(buf)-1, 0, NULL, NULL);
        if (n > 0) {
            buf[n] = '\0';
            
            if (strncmp(buf, "SCAN", 4) == 0) {
                system("bluetoothctl --timeout 20 scan on > /dev/null 2>&1 &");
                scan_bluetooth_devices();
            } 
            else if (strncmp(buf, "CALIBRATE", 9) == 0) {
                run_inband_calibration();
                save_cache();
            } 
            else if (strncmp(buf, "OFFSET", 6) == 0) {
                int idx; float val;
                if (sscanf(buf, "OFFSET %d %f", &idx, &val) == 2 && idx >= 0 && idx < D.n) {
                    pthread_mutex_lock(&engine_lock);
                    if (D.spk[idx].active) {
                        D.spk[idx].hw_offset_ms += val;
                        
                        /* LIVE AUTO-NORMALIZATION (Same as keyboard) */
                        if (D.spk[idx].hw_offset_ms < 0) {
                            double shift = fabs(D.spk[idx].hw_offset_ms);
                            session_base_shift -= shift;
                            for (int i = 0; i < D.n; i++) {
                                if (D.spk[i].active) {
                                    pthread_mutex_lock(&D.spk[i].lock);
                                    D.spk[i].hw_offset_ms += shift;
                                    D.spk[i].delay_line_frames = (size_t)(D.spk[i].hw_offset_ms / 1000.0 * RATE);
                                    pthread_mutex_unlock(&D.spk[i].lock);
                                }
                            }
                        } else {
                            pthread_mutex_lock(&D.spk[idx].lock);
                            D.spk[idx].delay_line_frames = (size_t)(D.spk[idx].hw_offset_ms / 1000.0 * RATE);
                            pthread_mutex_unlock(&D.spk[idx].lock);
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);
                }
            }
            else if (strncmp(buf, "ADD", 3) == 0) {
                char mac[18], name[64];
                if (sscanf(buf, "ADD %17s %63[^\n]", mac, name) == 2) {
                    HotplugRequest *req = malloc(sizeof(HotplugRequest));
                    strcpy(req->mac, mac); strcpy(req->name, name);
                    pthread_t hp_thread;
                    pthread_create(&hp_thread, NULL, hotplug_thread_fn, req);
                    pthread_detach(hp_thread); 
                }
            }
            else if (strncmp(buf, "VOLUME", 6) == 0) {
                char mac[18]; float val;
                if (sscanf(buf, "VOLUME %17s %f", mac, &val) == 2) {
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        if (strcmp(D.spk[i].addr, mac) == 0) {
                            D.spk[i].gain = val / 100.0f; /* Scale 0-100 slider to 0.0-1.0 */
                            break;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);
                }
            }
        }

        /* --- 2. TRANSMIT JSON STATE --- */
        char json[4096];
        int pos = snprintf(json, sizeof(json), "{\"target_frames\":%.0f,\"n\":%d,\"speakers\":[", D.target_frames, D.n);
        
        pthread_mutex_lock(&engine_lock);
        for (int i = 0; i < D.n; i++) {
            Speaker *s = &D.spk[i];
            pthread_mutex_lock(&s->lock);
            pos += snprintf(json + pos, sizeof(json) - pos, 
                "{\"id\":%d,\"name\":\"%s\",\"mac\":\"%s\",\"active\":%s,\"valid\":%s,\"error_ms\":%.1f,\"offset_ms\":%.1f,\"locked\":%s}%s",
                i, s->name, s->addr, 
                s->active ? "true" : "false", 
                s->timing_valid ? "true" : "false",
                s->error_frames * 1000.0 / RATE,
                s->hw_offset_ms,
                s->converged ? "true" : "false",
                (i == D.n - 1) ? "" : ",");
            pthread_mutex_unlock(&s->lock);
        }
        pthread_mutex_unlock(&engine_lock);
        
        pos += snprintf(json + pos, sizeof(json) - pos, "],\"scanner\":[");
        for (int i = 0; i < found_count; i++) {
            pos += snprintf(json + pos, sizeof(json) - pos,
                "{\"name\":\"%s\",\"mac\":\"%s\"}%s",
                found_devs[i].name, found_devs[i].mac,
                (i == found_count - 1) ? "" : ",");
        }
        snprintf(json + pos, sizeof(json) - pos, "]}");

        sendto(sock, json, strlen(json), 0, (struct sockaddr *)&tx_addr, sizeof(tx_addr));
        usleep(100000); /* 10 Hz UI Refresh Rate */
    }
    close(sock);
    return NULL;
}

/* ==============================================================================
 * Master Control & UI Thread
 * ============================================================================== */

/* ==============================================================================
 * Master Control & UI Thread (With Cache Integration)
 * ============================================================================== */

static void *pid_thread_fn(void *arg) {
    (void)arg;
    int iter = 0;
    char c;
    int step_ms = 1; 
    int selected_spk = 0; 

    size_t target_dist = D.target_frames;
    const double DEADBAND_FRAMES = 48.0; 
    double smoothed_dist[MAX_SPEAKERS] = {0};

    while (D.running) {
        iter++;

        /* --- 1. KEYBOARD STATE MACHINE --- */
        if (tty_fd != -1) {
            while (read(tty_fd, &c, 1) == 1) {
                if (c == 'q' || c == 'Q') { 
                    if (ui_state == 1) { 
                        ui_state = 0; 
                        system("bluetoothctl scan off > /dev/null 2>&1 &"); 
                        continue; 
                    } else { 
                        save_cache(); 
                        D.running = false; 
                        break; 
                    }
                }
                
                if (ui_state == 0) {
                    if (c == 's' || c == 'S') { 
                        ui_state = 1; 
                        system("bluetoothctl --timeout 20 scan on > /dev/null 2>&1 &");
                        scan_bluetooth_devices(); 
                        continue; 
                    }
                    if (c == 'c' || c == 'C') { clear_cache(); continue; }
                    if (c == 'a' || c == 'A') {
                        if (D.n < 2) continue;
                        printf("\033[2J\033[H\r");
                        printf(BOLD "╔══════════════════════════════════════════════════════════╗\r\n"
                                    "║    Acoustic Auto-Calibration (Stand back...)             ║\r\n"
                                    "╚══════════════════════════════════════════════════════════╝\r\n\r\n" R);
                        run_inband_calibration();
                        save_cache();
                        sleep(3); 
                        continue;
                    }

                    if (c >= '1' && c <= '8') {
                        int idx = c - '1';
                        if (idx < D.n) selected_spk = idx;
                    }

                    if (c == '\033') { 
                        char seq[2];
                        if (read(tty_fd, &seq[0], 1) == 0) continue;
                        if (read(tty_fd, &seq[1], 1) == 0) continue;

                        if (seq[0] == '[') {
                            pthread_mutex_lock(&engine_lock);
                            if (selected_spk < D.n && D.spk[selected_spk].active) {
                                if (seq[1] == 'A') D.spk[selected_spk].hw_offset_ms += step_ms; 
                                if (seq[1] == 'B') D.spk[selected_spk].hw_offset_ms -= step_ms; 
                                
                                if (D.spk[selected_spk].hw_offset_ms < 0) {
                                    double shift = fabs(D.spk[selected_spk].hw_offset_ms);
                                    session_base_shift -= shift; 
                                    for (int i = 0; i < D.n; i++) {
                                        if (D.spk[i].active) {
                                            pthread_mutex_lock(&D.spk[i].lock);
                                            D.spk[i].hw_offset_ms += shift;
                                            D.spk[i].delay_line_frames = (size_t)(D.spk[i].hw_offset_ms / 1000.0 * RATE);
                                            pthread_mutex_unlock(&D.spk[i].lock);
                                        }
                                    }
                                } else {
                                    pthread_mutex_lock(&D.spk[selected_spk].lock);
                                    double off = D.spk[selected_spk].hw_offset_ms;
                                    D.spk[selected_spk].delay_line_frames = (size_t)(off / 1000.0 * RATE);
                                    pthread_mutex_unlock(&D.spk[selected_spk].lock);
                                }
                            }
                            pthread_mutex_unlock(&engine_lock);
                        }
                    }
                }
                else if (ui_state == 1) {
                    if (c == '\033') { ui_state = 0; system("bluetoothctl scan off > /dev/null 2>&1 &"); continue; } 
                    if (c == 'r' || c == 'R') { scan_bluetooth_devices(); continue; }
                    
                    if (c >= '1' && c <= '9') {
                        int idx = c - '1';
                        if (idx < found_count && D.n < MAX_SPEAKERS) {
                            HotplugRequest *req = malloc(sizeof(HotplugRequest));
                            strcpy(req->mac, found_devs[idx].mac);
                            strcpy(req->name, found_devs[idx].name);
                            pthread_t hp_thread;
                            pthread_create(&hp_thread, NULL, hotplug_thread_fn, req);
                            pthread_detach(hp_thread); 
                            ui_state = 0; 
                            system("bluetoothctl scan off > /dev/null 2>&1 &");
                        }
                    }
                }
            }
        }

        /* --- 2. PID MATH --- */
        pthread_mutex_lock(&engine_lock); 
        for (int i = 0; i < D.n; i++) {
            Speaker *s = &D.spk[i];
            if (!s->active) continue; 

            pthread_mutex_lock(&s->lock);
            if (!s->timing_valid) { 
                pthread_mutex_unlock(&s->lock); 
                continue; 
            }

            size_t actual_dist = s->instantaneous_dist;
            
            if (smoothed_dist[i] == 0 || fabs(smoothed_dist[i] - (double)actual_dist) > (RATE / 10)) {
                smoothed_dist[i] = (double)actual_dist;
            } else {
                /* JITTER IMMUNITY: 0.01 multiplier (2-second smoothing curve). 
                   The PID will now completely ignore Wi-Fi lag spikes. */
                smoothed_dist[i] = (0.01 * (double)actual_dist) + (0.99 * smoothed_dist[i]);
            }

            s->error_frames = smoothed_dist[i] - (double)target_dist;
            s->converged = fabs(s->error_frames) < DEADBAND_FRAMES;

            s->pid.target = (double)target_dist;
            double corr = pid_step(&s->pid, smoothed_dist[i]);
            
            if (fabs(s->error_frames) > DEADBAND_FRAMES) {
                if (fabs(s->error_frames) < 480.0) { corr *= 0.5; }
                s->correction = corr;
                if (!D.dry_run) s->rewind_accum += corr;
            } else {
                s->correction = 0;
                pid_reset(&s->pid); 
            }
            pthread_mutex_unlock(&s->lock);
        }
        pthread_mutex_unlock(&engine_lock);

        /* --- 3. UI RENDERING --- */
        if (iter % 5 == 0) { 
            printf("\033[2J\033[H");
            
            if (ui_state == 1) {
                printf(BOLD "╔══════════════════════════════════════════════════════════╗\n"
                            "║    Scan: Available Bluetooth Devices                     ║\n"
                            "╚══════════════════════════════════════════════════════════╝\n\n" R);
                
                if (found_count == 0) {
                    printf("  " YL "Scanning the airwaves... Press [R] to refresh." R "\n\n");
                } else {
                    printf("  Found %d devices ready to add:\n\n", found_count);
                    for (int i = 0; i < found_count; i++) {
                        const char *status = found_devs[i].is_connected ? GR "[ONLINE] " R : DIM "[OFFLINE]" R;
                        printf("  " CY "[%d]" R "  %s  " BOLD "%-20s" R "  " DIM "(%s)" R "\n", 
                               i + 1, status, found_devs[i].name, found_devs[i].mac);
                    }
                    printf("\n");
                }
                
                printf(BOLD "  --- SCANNER CONTROLS ---" R "\n");
                printf("  [1-9]        Connect & Add Device\n");
                printf("  [R]          Refresh List\n");
                printf("  [Q / ESC]    Return to Dashboard\n");
                fflush(stdout);
            } 
            else {
                printf(BOLD "╔══════════════════════════════════════════════════════════╗\n"
                            "║    BlueALSA Multi-Speaker Live Sync · bluealsa_sync      ║\n"
                            "╚══════════════════════════════════════════════════════════╝\n" R);

                time_t now = time(NULL); struct tm *t = localtime(&now);
                printf("  Ring Buffer Target Depth: " CY "%.0f fr (%.1f ms)" R
                       "   Iter %d   %02d:%02d:%02d\n\n",
                       (double)target_dist, (double)target_dist*1000.0/RATE,
                       iter, t->tm_hour, t->tm_min, t->tm_sec);

                pthread_mutex_lock(&engine_lock);
                for (int i = 0; i < D.n; i++) {
                    Speaker *s = &D.spk[i];
                    pthread_mutex_lock(&s->lock);
                    bool valid    = s->timing_valid;
                    double meas   = valid ? (double)s->delay_frames : 0;
                    int xruns     = s->xruns;
                    pthread_mutex_unlock(&s->lock);

                    const char *selector = (i == selected_spk) ? CY "▶ " R : "  ";
                    printf("%s" BOLD "%s" R "  " DIM "%s" R "\n", selector, s->name, s->addr);

                    if (!s->active) {
                        printf("    " RD "DISCONNECTED" R "\n\n");
                        continue;
                    }

                    if (!valid) { printf("    " YL "BUFFERING..." R "\n\n"); continue; }

                    double ratio = smoothed_dist[i] / ((double)target_dist * 1.5);
                    if (ratio > 1.0) ratio = 1.0;
                    if (ratio < 0.0) ratio = 0.0;
                    int filled = (int)(ratio * 26);
                    double ea   = fabs(s->error_frames);
                    const char *col = ea < DEADBAND_FRAMES ? GR : ea < 1000 ? YL : RD;

                    printf("    %s", col);
                    for (int b = 0; b < 26; b++)
                        printf("%s", b < filled ? "█" : DIM "░" R);
                    
                    printf(R "  ALSA Delay: %.0f fr\n", meas);

                    printf("    error %+6.0f fr (%+.1f ms)  corr %+.0f fr  "
                           "xruns %d  %s\n",
                           s->error_frames, s->error_frames*1000.0/RATE,
                           s->correction, xruns,
                           s->converged ? GR "✓ locked" R : YL "syncing" R);
                    
                    printf("    floor %.0f fr (%.1f ms)  " CY "[LIVE Offset: %+.1f ms]" R "  samples %d\n\n",
                       s->floor_frames, s->floor_frames*1000.0/RATE, s->hw_offset_ms, s->samples);
                }

                if (D.n >= 2) {
                    double max_val = -1e9, min_val = 1e9;
                    int valid_count = 0;
                    for (int i = 0; i < D.n; i++) {
                        if (D.spk[i].timing_valid && D.spk[i].active && smoothed_dist[i] > 0) {
                            if (smoothed_dist[i] > max_val) max_val = smoothed_dist[i];
                            if (smoothed_dist[i] < min_val) min_val = smoothed_dist[i];
                            valid_count++;
                        }
                    }
                    if (valid_count >= 2) {
                        double drift_spread = max_val - min_val;
                        const char *dc = drift_spread < 96 ? GR : drift_spread < 300 ? YL : RD;
                        printf("  Total System Spread (Max-Min): %s%.0f fr (%.2f ms)" R "\n", 
                                dc, drift_spread, drift_spread*1000.0/RATE);
                    }
                }
                pthread_mutex_unlock(&engine_lock);
                
                printf("\n" BOLD "  --- LIVE TUNING CONTROLS ---" R "\n");
                if (D.n > 0) {
                    printf("  [1-%d]        Select Speaker to tune (Currently: %s)\n", D.n, D.spk[selected_spk].name);
                }
                printf("  [Up/Down]   Adjust Offset for selected speaker\n");
                printf("  [S]         Scan & Add Bluetooth Device\n");
                printf("  [A]         Run In-Band Acoustic Auto-Calibration\r\n"); 
                printf("  [C]         Clear Offset Cache\n");
                printf("  [Q]         Save & Quit\n");
                
                fflush(stdout);
            }
        }
        usleep(D.poll_ms * 1000);
    }
    return NULL;
}

/* ==============================================================================
 * Application Boot & Teardown
 * ============================================================================== */

static void on_signal(int s) { (void)s; D.running = false; }

static void usage(const char *p) {
    fprintf(stderr,
        "Usage: %s [options]\n"
        "  --dev1 to --dev8 MAC      BT speaker MAC addresses\n"
        "  --source DEV              ALSA capture device (default: stdin)\n"
        "  --mic DEV                 Raw ALSA mic for auto-calib (e.g. plughw:0,0)\n"
        "  --headroom-ms N           Extra headroom ms (default: 10)\n"
        "  --poll-ms N               PID poll interval ms (default: 20)\n"
        "  --dry-run                 No corrections\n"
        "  --gain1 to --gain8 F      Digital volume multiplier (default 1.0)\n"
        "  --offset1 to --offset8 ms Hardware latency compensation in ms\n"
        "  --Kp/Ki/Kd F              PID gains\n\n"
        "Example:\n"
        "  parec ... | sudo chrt -f 99 %s --dev1 B0:F1...\n",
        p, p);
    exit(1);
}

int main(int argc, char *argv[]) {
    D.headroom_frames = DEFAULT_HR_MS / 1000.0 * RATE;
    D.poll_ms  = DEFAULT_POLL_MS;
    D.tel_port = DEFAULT_TEL_PORT;
    D.target_frames = PERIOD_FRAMES * 12;
    
    // Keep PID aggressive enough to handle network jitter
    D.Kp = 1.5;  
    D.Ki = 0.05; 
    D.Kd = 0.2;
    D.n = 0;
    strcpy(D.src_dev, "");
    strcpy(D.mic_dev, "");

    /* Empty initialization for all slots */
    for (int i = 0; i < MAX_SPEAKERS; i++) {
        D.spk[i].gain = 1.0f;
        D.spk[i].hw_offset_ms = -9999.0;
        D.spk[i].delay_line = NULL;
        D.spk[i].active = false;
        
        /* Add these three lines */
        D.spk[i].ping_sig = NULL;
        D.spk[i].ping_len = 0;
        D.spk[i].ping_pos = 0;
        
        pthread_mutex_init(&D.spk[i].lock, NULL);
    }

    /* Parse command line arguments */
    for (int i = 1; i < argc; i++) {
        int idx;
        if (sscanf(argv[i], "--dev%d", &idx) == 1 && i + 1 < argc) {
            idx--; 
            if (idx >= 0 && idx < MAX_SPEAKERS) {
                Speaker *s = &D.spk[idx];
                strncpy(s->addr, argv[++i], 17);
                snprintf(s->dev, 72, "bluealsa:DEV=%s,PROFILE=a2dp", s->addr);
                snprintf(s->name, 32, "Speaker-%d", idx + 1);
                s->active = true;
                if (idx + 1 > D.n) D.n = idx + 1; 
            }
        }
        else if (sscanf(argv[i], "--offset%d", &idx) == 1 && i + 1 < argc) {
            idx--; if (idx >= 0 && idx < MAX_SPEAKERS) D.spk[idx].hw_offset_ms = atof(argv[++i]);
        }
        else if (sscanf(argv[i], "--gain%d", &idx) == 1 && i + 1 < argc) {
            idx--; if (idx >= 0 && idx < MAX_SPEAKERS) D.spk[idx].gain = atof(argv[++i]);
        }
        else if (!strcmp(argv[i],"--source")      && i+1<argc) strncpy(D.src_dev, argv[++i], 63);
        else if (!strcmp(argv[i],"--mic")         && i+1<argc) strncpy(D.mic_dev, argv[++i], 63); 
        else if (!strcmp(argv[i],"--headroom-ms") && i+1<argc) D.headroom_frames = atof(argv[++i])/1000.0*RATE;
        else if (!strcmp(argv[i],"--poll-ms")     && i+1<argc) D.poll_ms = atoi(argv[++i]);
        else if (!strcmp(argv[i],"--tel-port")    && i+1<argc) D.tel_port = atoi(argv[++i]);
        else if (!strcmp(argv[i],"--dry-run"))    D.dry_run = true;
        else if (!strcmp(argv[i],"--Kp") && i+1<argc) D.Kp = atof(argv[++i]);
        else if (!strcmp(argv[i],"--Ki") && i+1<argc) D.Ki = atof(argv[++i]);
        else if (!strcmp(argv[i],"--Kd") && i+1<argc) D.Kd = atof(argv[++i]);
        else { fprintf(stderr,"Unknown arg: %s\n",argv[i]); usage(argv[0]); }
    }

    /* WARM START: Apply cached offsets unless overridden by CLI */
    load_cache();
    
    for (int i = 0; i < MAX_SPEAKERS; i++) {
        if (D.spk[i].hw_offset_ms == -9999.0) {
            D.spk[i].hw_offset_ms = get_cached_offset(D.spk[i].addr);
        }
    }

    /* Normalize HW offsets (Calculate minimum baseline among active speakers) */
    double min_offset = 1e9;
    bool found_active = false;
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].active) {
            if (D.spk[i].hw_offset_ms < min_offset) {
                min_offset = D.spk[i].hw_offset_ms;
            }
            found_active = true;
        }
    }
    if (!found_active) min_offset = 0.0;

    /* BANK THE SHIFT FOR UNIVERSAL TIMELINE */
    session_base_shift += min_offset;

    printf("\n[INIT] Normalizing HW Offsets (Base shift: %+.1f ms)...\n", min_offset);
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        D.spk[i].hw_offset_ms -= min_offset; 
        
        size_t max_delay_frames = (size_t)(2.0 * RATE); 
        D.spk[i].delay_line = calloc(max_delay_frames, BYTES_PER_FRAME);
        D.spk[i].delay_pos = 0;
        
        if (D.spk[i].hw_offset_ms > 0) {
            D.spk[i].delay_line_frames = (size_t)((D.spk[i].hw_offset_ms / 1000.0) * RATE);
            printf("       %s : Warm starting with %.1f ms delay\n", D.spk[i].name, D.spk[i].hw_offset_ms);
        } else {
            D.spk[i].hw_offset_ms = 0.0;
            D.spk[i].delay_line_frames = 0;
            printf("       %s : starting at zero delay baseline\n", D.spk[i].name);
        }
    }

    printf("\n[INIT] Opening PCM handles...\n");
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        printf("       [%s] ... ", D.spk[i].addr); fflush(stdout);
        if (open_playback(&D.spk[i].pcm, D.spk[i].dev) < 0) {
            printf(RD "FAIL" R "\n");
            D.spk[i].active = false; 
            continue;
        }
        printf(GR "OK" R "\n");
    }

    if (strlen(D.src_dev)) {
        printf("[INIT] Source: %s ... ", D.src_dev); fflush(stdout);
        snd_pcm_open(&D.src_pcm, D.src_dev, SND_PCM_STREAM_CAPTURE, 0);
        snd_pcm_hw_params_t *hw; snd_pcm_hw_params_alloca(&hw);
        snd_pcm_hw_params_any(D.src_pcm, hw);
        snd_pcm_hw_params_set_access(D.src_pcm, hw, SND_PCM_ACCESS_RW_INTERLEAVED);
        snd_pcm_hw_params_set_format(D.src_pcm, hw, FORMAT);
        snd_pcm_hw_params_set_channels(D.src_pcm, hw, CHANNELS);
        unsigned int rate = RATE;
        snd_pcm_hw_params_set_rate_near(D.src_pcm, hw, &rate, 0);
        snd_pcm_hw_params(D.src_pcm, hw);
        printf(GR "OK" R "\n");
    } else {
        D.src_pcm = NULL;
        printf("[INIT] Source: stdin (S16LE 48kHz stereo)\n");
    }

    printf("[CAL]  Floor latency per speaker...\n");
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        printf("       %s [%s] ", D.spk[i].name, D.spk[i].addr);
        fflush(stdout);
        D.spk[i].floor_frames = calibrate_floor(&D.spk[i]);
        printf(" " GR "%.0f fr (%.1f ms)" R "\n", D.spk[i].floor_frames, D.spk[i].floor_frames * 1000.0 / RATE);
    }

    for (int i = 0; i < D.n; i++) {
        D.spk[i].pid.Kp = D.Kp;
        D.spk[i].pid.Ki = D.Ki;
        D.spk[i].pid.Kd = D.Kd;
        pid_reset(&D.spk[i].pid);
    }

    signal(SIGINT, on_signal); signal(SIGTERM, on_signal);

    enable_raw_mode();

    D.running = true;
    pthread_create(&D.reader_thread, NULL, reader_thread_fn, NULL);

    usleep(200000);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].active) {
            pthread_create(&D.spk[i].write_thread, &attr, speaker_write_fn, &D.spk[i]);
        }
    }
    pthread_attr_destroy(&attr);

    pthread_create(&D.pid_thread, NULL, pid_thread_fn, NULL);

    pthread_t tel_thread;
    pthread_create(&tel_thread, NULL, telemetry_thread_fn, NULL);

    pthread_join(D.reader_thread, NULL);
    D.running = false;
    pthread_join(D.pid_thread, NULL);
    pthread_join(tel_thread, NULL);
    
    usleep(500000); 

    printf("\n[STOP] Saving state and closing...\n");
    save_cache(); /* Final dump of offsets to disk before shutdown */
    
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].pcm) {
            snd_pcm_drop(D.spk[i].pcm); 
            snd_pcm_close(D.spk[i].pcm);
        }
        if (D.spk[i].delay_line) free(D.spk[i].delay_line);
    }
    if (D.src_pcm) snd_pcm_close(D.src_pcm);
    printf("[STOP] Done.\n");
    return 0;
}