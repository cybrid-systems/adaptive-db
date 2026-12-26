#define _GNU_SOURCE
/* native/adb_ext.c — C11 Native Data Plane for adaptive-db (aura_ext ABI 1)
 *
 * Compact columnar immutable Segment (36 bytes/row: int64 id/ts/amount +
 * int32 tenant/status/tag_code), O(N) ZoneMap + checksum + sortedness flags,
 * zero-copy streaming CSV loader, O(log N) PK binary search + lazy PK hash,
 * and tight columnar scan / count / status-aggregation primitives.
 */
#include <ctype.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <sched.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif
static inline void adb_maybe_trim(int force) {
#ifdef __GLIBC__
    static uint32_t trim_ctr = 0;
    if (force || ((++trim_ctr & 15u) == 0)) malloc_trim(0);
#else
    (void)force;
#endif
}

#include "aura_ext.h"

const uint32_t aura_ext_abi = AURA_EXT_ABI;
const uint32_t aura_ext_value_abi = AURA_VALUE_ABI;

static const aura_host_api* g_host = NULL;

static aura_v fail(const char* msg) {
    return g_host->make_error(msg);
}

/* Standard 20-tag dictionary matching storage/schema.aura TAGS */
#define ADB_STD_TAG_COUNT 20
static const char* const k_std_tags[ADB_STD_TAG_COUNT] = {
    "web", "ios", "android", "api", "batch",
    "email", "sms", "push", "webhook", "cron",
    "partner-a", "partner-b", "partner-c", "ads", "organic",
    "referral", "support", "billing", "risk", "other"
};
static const uint8_t k_std_tag_lens[ADB_STD_TAG_COUNT] = {
    3, 3, 7, 3, 5,
    5, 3, 4, 7, 4,
    9, 9, 9, 3, 7,
    8, 7, 7, 4, 5
};

enum {
    COL_ID = 0,
    COL_TS = 1,
    COL_TENANT = 2,
    COL_STATUS = 3,
    COL_AMOUNT = 4,
    COL_TAG = 5
};

#define ADB_SEG_MAGIC 0x41444253u /* 'ADBS' */
#define ADB_BLD_MAGIC 0x41444242u /* 'ADBB' */

enum {
    ADB_ENC_WIDE    = 0,
    ADB_ENC_STRIDE1 = 1,
    ADB_ENC_DELTA32 = 2,
    ADB_ENC_U16     = 3,
    ADB_ENC_U8      = 4
};

struct adb_segment;
typedef struct adb_cache_node {
    struct adb_segment* seg;
    int col;
    size_t bytes;
    uint32_t pin_count;
    int in_lru;
    struct adb_cache_node* prev;
    struct adb_cache_node* next;
} adb_cache_node;

typedef struct adb_col_cache {
    uint32_t magic;
    pthread_mutex_t mu;
    size_t budget_bytes;
    size_t used_bytes;
    size_t peak_used_bytes;
    adb_cache_node* head;
    adb_cache_node* tail;
    uint64_t hits;
    uint64_t misses;
    uint64_t evictions;
    uint64_t evicted_bytes;
    uint64_t pread_ops;
    uint64_t pread_bytes;
    uint64_t flush_segs;
    uint64_t flush_bytes;
} adb_col_cache;

typedef struct adb_segment {
    uint32_t magic;
    uint32_t nrows;
    uint32_t cap;
    int64_t* ids;
    int64_t* tss;
    int32_t* tenants;
    int32_t* statuses;
    int64_t* amounts;
    int32_t* tag_codes;

    /* Compact immutable column storage (populated by adb_seg_compute_meta) */
    uint8_t   id_enc;
    uint8_t   ts_enc;
    uint8_t   ten_enc;
    uint8_t   st_enc;
    uint8_t   amt_enc;
    uint8_t   tag_enc;
    int64_t   id_base;
    int64_t   ts_base;
    int64_t   amt_base;
    uint32_t* ids_u32;
    uint32_t* tss_u32;
    uint16_t* tenants_u16;
    uint8_t*  statuses_u8;
    uint16_t* amounts_u16;
    uint32_t* amounts_u32;
    uint8_t*  tags_u8;

    char**   tag_dict;
    size_t*  tag_lens;
    uint32_t tag_dict_len;
    uint32_t tag_dict_cap;

    int64_t  checksum;
    int      id_ordered;
    int      ts_ordered;
    int64_t  zm_min[6];
    int64_t  zm_max[6];

    /* Lazy open-addressing PK hash table for non-id-ordered segments */
    uint32_t  pk_cap;
    int64_t*  pk_keys;
    uint32_t* pk_vals; /* 1-based row index; 0 = empty */

    /* On-disk immutable columnar segment backing + bounded LRU cache hooks */
    int               on_disk;
    int               seg_fd;
    uint64_t          disk_seg_id;
    uint64_t          col_off[6];
    uint32_t          col_len[6];
    uint32_t          col_crc[6];
    uint8_t           col_resident[6];
    adb_col_cache*    cache;
    adb_cache_node    cache_nodes[6];
} adb_segment;

static void adb_cache_detach_seg(adb_segment* seg);

static inline int64_t seg_id_at(const adb_segment* s, uint32_t i) {
    if (s->id_enc == ADB_ENC_STRIDE1) return s->id_base + (int64_t)i;
    if (s->id_enc == ADB_ENC_DELTA32) return s->id_base + (int64_t)s->ids_u32[i];
    return s->ids[i];
}
static inline int64_t seg_ts_at(const adb_segment* s, uint32_t i) {
    if (s->ts_enc == ADB_ENC_STRIDE1) return s->ts_base + (int64_t)i;
    if (s->ts_enc == ADB_ENC_DELTA32) return s->ts_base + (int64_t)s->tss_u32[i];
    return s->tss[i];
}
static inline int32_t seg_ten_at(const adb_segment* s, uint32_t i) {
    return (s->ten_enc == ADB_ENC_U16) ? (int32_t)s->tenants_u16[i] : s->tenants[i];
}
static inline int32_t seg_st_at(const adb_segment* s, uint32_t i) {
    return (s->st_enc == ADB_ENC_U8) ? (int32_t)s->statuses_u8[i] : s->statuses[i];
}
static inline int64_t seg_amt_at(const adb_segment* s, uint32_t i) {
    if (s->amt_enc == ADB_ENC_U16) return s->amt_base + (int64_t)s->amounts_u16[i];
    if (s->amt_enc == ADB_ENC_DELTA32) return s->amt_base + (int64_t)s->amounts_u32[i];
    return s->amounts[i];
}
static inline int32_t seg_tag_at(const adb_segment* s, uint32_t i) {
    return (s->tag_enc == ADB_ENC_U8) ? (int32_t)s->tags_u8[i] : s->tag_codes[i];
}

typedef struct adb_builder {
    uint32_t magic;
    uint32_t nrows;
    uint32_t cap;
    int64_t* ids;
    int64_t* tss;
    int32_t* tenants;
    int32_t* statuses;
    int64_t* amounts;
    int32_t* tag_codes;
    char**   tag_dict;
    size_t*  tag_lens;
    uint32_t tag_dict_len;
    uint32_t tag_dict_cap;
} adb_builder;

static void adb_free_tag_dict(char** dict, size_t* lens, uint32_t len) {
    if (dict) {
        for (uint32_t i = ADB_STD_TAG_COUNT; i < len; i++) {
            free(dict[i]);
        }
        free(dict);
    }
    free(lens);
}

static int adb_init_tag_dict(char*** out_dict, size_t** out_lens, uint32_t* out_len, uint32_t* out_cap) {
    uint32_t cap = 32;
    char** dict = (char**)calloc(cap, sizeof(char*));
    size_t* lens = (size_t*)calloc(cap, sizeof(size_t));
    if (!dict || !lens) {
        free(dict);
        free(lens);
        return -1;
    }
    for (uint32_t i = 0; i < ADB_STD_TAG_COUNT; i++) {
        dict[i] = (char*)k_std_tags[i];
        lens[i] = k_std_tag_lens[i];
    }
    *out_dict = dict;
    *out_lens = lens;
    *out_len = ADB_STD_TAG_COUNT;
    *out_cap = cap;
    return 0;
}

static inline int32_t adb_find_std_tag(const char* s, size_t len) {
    if (len < 3 || len > 9) return -1;
    switch (s[0]) {
        case 'a':
            if (len == 3 && s[1] == 'p' && s[2] == 'i') return 3;
            if (len == 3 && s[1] == 'd' && s[2] == 's') return 13;
            if (len == 7 && memcmp(s, "android", 7) == 0) return 2;
            break;
        case 'b':
            if (len == 5 && memcmp(s, "batch", 5) == 0) return 4;
            if (len == 7 && memcmp(s, "billing", 7) == 0) return 17;
            break;
        case 'c':
            if (len == 4 && memcmp(s, "cron", 4) == 0) return 9;
            break;
        case 'e':
            if (len == 5 && memcmp(s, "email", 5) == 0) return 5;
            break;
        case 'i':
            if (len == 3 && s[1] == 'o' && s[2] == 's') return 1;
            break;
        case 'o':
            if (len == 7 && memcmp(s, "organic", 7) == 0) return 14;
            if (len == 5 && memcmp(s, "other", 5) == 0) return 19;
            break;
        case 'p':
            if (len == 4 && memcmp(s, "push", 4) == 0) return 7;
            if (len == 9 && memcmp(s, "partner-", 8) == 0) {
                if (s[8] == 'a') return 10;
                if (s[8] == 'b') return 11;
                if (s[8] == 'c') return 12;
            }
            break;
        case 'r':
            if (len == 8 && memcmp(s, "referral", 8) == 0) return 15;
            if (len == 4 && memcmp(s, "risk", 4) == 0) return 18;
            break;
        case 's':
            if (len == 3 && s[1] == 'm' && s[2] == 's') return 6;
            if (len == 7 && memcmp(s, "support", 7) == 0) return 16;
            break;
        case 'w':
            if (len == 3 && s[1] == 'e' && s[2] == 'b') return 0;
            if (len == 7 && memcmp(s, "webhook", 7) == 0) return 8;
            break;
        default:
            break;
    }
    return -1;
}

static int32_t adb_lookup_tag(const adb_segment* seg, const char* s, size_t len) {
    int32_t std = adb_find_std_tag(s, len);
    if (std >= 0) return std;
    for (uint32_t i = ADB_STD_TAG_COUNT; i < seg->tag_dict_len; i++) {
        if (seg->tag_lens[i] == len && memcmp(seg->tag_dict[i], s, len) == 0)
            return (int32_t)i;
    }
    return -1;
}

static int32_t adb_intern_tag(char*** pdict, size_t** plens, uint32_t* plen, uint32_t* pcap,
                              const char* s, size_t len) {
    int32_t std = adb_find_std_tag(s, len);
    if (std >= 0) return std;
    for (uint32_t i = ADB_STD_TAG_COUNT; i < *plen; i++) {
        if ((*plens)[i] == len && memcmp((*pdict)[i], s, len) == 0)
            return (int32_t)i;
    }
    if (*plen >= *pcap) {
        uint32_t ncap = (*pcap) * 2;
        char** nd = (char**)realloc(*pdict, ncap * sizeof(char*));
        size_t* nl = (size_t*)realloc(*plens, ncap * sizeof(size_t));
        if (!nd || !nl) return -1;
        *pdict = nd;
        *plens = nl;
        *pcap = ncap;
    }
    char* copy = (char*)malloc(len + 1);
    if (!copy) return -1;
    memcpy(copy, s, len);
    copy[len] = '\0';
    uint32_t idx = (*plen)++;
    (*pdict)[idx] = copy;
    (*plens)[idx] = len;
    return (int32_t)idx;
}

static void adb_seg_release_mem(adb_segment* seg) {
    if (!seg || seg->magic != ADB_SEG_MAGIC) return;
    adb_cache_detach_seg(seg);
    if (seg->seg_fd >= 0) { close(seg->seg_fd); seg->seg_fd = -1; }
    seg->on_disk = 0;
    free(seg->ids);         seg->ids = NULL;
    free(seg->tss);         seg->tss = NULL;
    free(seg->tenants);     seg->tenants = NULL;
    free(seg->statuses);    seg->statuses = NULL;
    free(seg->amounts);     seg->amounts = NULL;
    free(seg->tag_codes);   seg->tag_codes = NULL;
    free(seg->ids_u32);     seg->ids_u32 = NULL;
    free(seg->tss_u32);     seg->tss_u32 = NULL;
    free(seg->tenants_u16); seg->tenants_u16 = NULL;
    free(seg->statuses_u8); seg->statuses_u8 = NULL;
    free(seg->amounts_u16); seg->amounts_u16 = NULL;
    free(seg->amounts_u32); seg->amounts_u32 = NULL;
    free(seg->tags_u8);     seg->tags_u8 = NULL;
    adb_free_tag_dict(seg->tag_dict, seg->tag_lens, seg->tag_dict_len);
    seg->tag_dict = NULL;  seg->tag_lens = NULL; seg->tag_dict_len = 0;
    free(seg->pk_keys);    seg->pk_keys = NULL;
    free(seg->pk_vals);    seg->pk_vals = NULL;
    seg->pk_cap = 0;
    seg->nrows = 0;
    seg->magic = 0;
}

static void adb_seg_finalizer(void* ptr) {
    adb_segment* seg = (adb_segment*)ptr;
    if (!seg) return;
    adb_seg_release_mem(seg);
    free(seg);
}

#include "adb_disk_cache.h"

static void adb_bld_finalizer(void* ptr) {
    adb_builder* b = (adb_builder*)ptr;
    if (!b) return;
    if (b->magic == ADB_BLD_MAGIC) {
        free(b->ids);
        free(b->tss);
        free(b->tenants);
        free(b->statuses);
        free(b->amounts);
        free(b->tag_codes);
        adb_free_tag_dict(b->tag_dict, b->tag_lens, b->tag_dict_len);
        b->magic = 0;
    }
    free(b);
}

static adb_segment* unwrap_seg(aura_v v) {
    void* p = NULL;
    if (g_host->handle_ptr(v, &p) != 0 || !p) return NULL;
    adb_segment* seg = (adb_segment*)p;
    return (seg->magic == ADB_SEG_MAGIC) ? seg : NULL;
}

static adb_builder* unwrap_bld(aura_v v) {
    void* p = NULL;
    if (g_host->handle_ptr(v, &p) != 0 || !p) return NULL;
    adb_builder* b = (adb_builder*)p;
    return (b->magic == ADB_BLD_MAGIC) ? b : NULL;
}

static void adb_seg_compute_meta(adb_segment* seg) {
    uint32_t n = seg->nrows;
    seg->checksum = 0;
    seg->id_ordered = 1;
    seg->ts_ordered = 1;
    if (n == 0) {
        for (int c = 0; c < 6; c++) {
            seg->zm_min[c] = 0;
            seg->zm_max[c] = 0;
        }
        return;
    }
    int64_t id0 = seg->ids[0], ts0 = seg->tss[0];
    int64_t te0 = seg->tenants[0], st0 = seg->statuses[0];
    int64_t am0 = seg->amounts[0], tg0 = seg->tag_codes[0];
    int64_t mn[6] = {id0, ts0, te0, st0, am0, tg0};
    int64_t mx[6] = {id0, ts0, te0, st0, am0, tg0};
    int64_t csum = id0;
    int id_ord = 1, ts_ord = 1;
    int64_t prev_id = id0, prev_ts = ts0;

    for (uint32_t i = 1; i < n; i++) {
        int64_t id = seg->ids[i];
        int64_t ts = seg->tss[i];
        int64_t te = seg->tenants[i];
        int64_t st = seg->statuses[i];
        int64_t am = seg->amounts[i];
        int64_t tg = seg->tag_codes[i];
        csum += id;
        if (id <= prev_id) id_ord = 0;
        if (ts < prev_ts) ts_ord = 0;
        prev_id = id;
        prev_ts = ts;
        if (id < mn[0]) mn[0] = id;
        if (id > mx[0]) mx[0] = id;
        if (ts < mn[1]) mn[1] = ts;
        if (ts > mx[1]) mx[1] = ts;
        if (te < mn[2]) mn[2] = te;
        if (te > mx[2]) mx[2] = te;
        if (st < mn[3]) mn[3] = st;
        if (st > mx[3]) mx[3] = st;
        if (am < mn[4]) mn[4] = am;
        if (am > mx[4]) mx[4] = am;
        if (tg < mn[5]) mn[5] = tg;
        if (tg > mx[5]) mx[5] = tg;
    }
    seg->checksum = csum;
    seg->id_ordered = id_ord;
    seg->ts_ordered = ts_ord;
    for (int c = 0; c < 6; c++) {
        seg->zm_min[c] = mn[c];
        seg->zm_max[c] = mx[c];
    }

    /* Compact immutable segment columns in-place to narrow lossless representations */
    if (seg->ids) {
        if (id_ord && (uint64_t)(mx[0] - mn[0]) == (uint64_t)(n - 1) && seg->ids[0] == mn[0]) {
            seg->id_enc = ADB_ENC_STRIDE1;
            seg->id_base = mn[0];
            free(seg->ids);
            seg->ids = NULL;
        } else if ((uint64_t)(mx[0] - mn[0]) <= (uint64_t)UINT32_MAX) {
            uint32_t* u = (uint32_t*)malloc((size_t)n * sizeof(uint32_t));
            if (u) {
                int64_t base = mn[0];
                for (uint32_t i = 0; i < n; i++) u[i] = (uint32_t)(seg->ids[i] - base);
                seg->ids_u32 = u;
                seg->id_base = base;
                seg->id_enc = ADB_ENC_DELTA32;
                free(seg->ids);
                seg->ids = NULL;
            }
        }
    }
    if (seg->tss) {
        int ts_stride1 = 0;
        if (ts_ord && (uint64_t)(mx[1] - mn[1]) == (uint64_t)(n - 1) && seg->tss[0] == mn[1]) {
            ts_stride1 = 1;
            int64_t base = mn[1];
            for (uint32_t i = 1; i < n; i++) {
                if (seg->tss[i] != base + (int64_t)i) { ts_stride1 = 0; break; }
            }
        }
        if (ts_stride1) {
            seg->ts_enc = ADB_ENC_STRIDE1;
            seg->ts_base = mn[1];
            free(seg->tss);
            seg->tss = NULL;
        } else if ((uint64_t)(mx[1] - mn[1]) <= (uint64_t)UINT32_MAX) {
            uint32_t* u = (uint32_t*)malloc((size_t)n * sizeof(uint32_t));
            if (u) {
                int64_t base = mn[1];
                for (uint32_t i = 0; i < n; i++) u[i] = (uint32_t)(seg->tss[i] - base);
                seg->tss_u32 = u;
                seg->ts_base = base;
                seg->ts_enc = ADB_ENC_DELTA32;
                free(seg->tss);
                seg->tss = NULL;
            }
        }
    }
    if (seg->tenants && mn[2] >= 0 && mx[2] <= 65535) {
        uint16_t* u = (uint16_t*)malloc((size_t)n * sizeof(uint16_t));
        if (u) {
            for (uint32_t i = 0; i < n; i++) u[i] = (uint16_t)seg->tenants[i];
            seg->tenants_u16 = u;
            seg->ten_enc = ADB_ENC_U16;
            free(seg->tenants);
            seg->tenants = NULL;
        }
    }
    if (seg->statuses && mn[3] >= 0 && mx[3] <= 255) {
        uint8_t* u = (uint8_t*)malloc((size_t)n * sizeof(uint8_t));
        if (u) {
            for (uint32_t i = 0; i < n; i++) u[i] = (uint8_t)seg->statuses[i];
            seg->statuses_u8 = u;
            seg->st_enc = ADB_ENC_U8;
            free(seg->statuses);
            seg->statuses = NULL;
        }
    }
    if (seg->amounts) {
        uint64_t span = (uint64_t)(mx[4] - mn[4]);
        if (span <= 65535ULL) {
            uint16_t* u = (uint16_t*)malloc((size_t)n * sizeof(uint16_t));
            if (u) {
                int64_t base = mn[4];
                for (uint32_t i = 0; i < n; i++) u[i] = (uint16_t)(seg->amounts[i] - base);
                seg->amounts_u16 = u;
                seg->amt_base = base;
                seg->amt_enc = ADB_ENC_U16;
                free(seg->amounts);
                seg->amounts = NULL;
            }
        } else if (span <= (uint64_t)UINT32_MAX) {
            uint32_t* u = (uint32_t*)malloc((size_t)n * sizeof(uint32_t));
            if (u) {
                int64_t base = mn[4];
                for (uint32_t i = 0; i < n; i++) u[i] = (uint32_t)(seg->amounts[i] - base);
                seg->amounts_u32 = u;
                seg->amt_base = base;
                seg->amt_enc = ADB_ENC_DELTA32;
                free(seg->amounts);
                seg->amounts = NULL;
            }
        }
    }
    if (seg->tag_codes && mn[5] >= 0 && mx[5] <= 255) {
        uint8_t* u = (uint8_t*)malloc((size_t)n * sizeof(uint8_t));
        if (u) {
            for (uint32_t i = 0; i < n; i++) u[i] = (uint8_t)seg->tag_codes[i];
            seg->tags_u8 = u;
            seg->tag_enc = ADB_ENC_U8;
            free(seg->tag_codes);
            seg->tag_codes = NULL;
        }
    }
    seg->cap = n;
}

static size_t adb_seg_bytes(const adb_segment* seg) {
    size_t b = sizeof(adb_segment);
    for (int c = 0; c < 6; c++) {
        if (!seg->on_disk || seg->col_resident[c]) b += adb_seg_col_bytes(seg, c);
    }
    for (uint32_t i = ADB_STD_TAG_COUNT; i < seg->tag_dict_len; i++) {
        b += seg->tag_lens[i] + 1;
    }
    return b;
}

static inline uint32_t seg_ts_lower_bound(const adb_segment* seg, int64_t lo) {
    uint32_t n = seg->nrows;
    if (n == 0) return 0;
    if (seg->ts_enc == ADB_ENC_STRIDE1) {
        if (lo <= seg->ts_base) return 0;
        uint64_t d = (uint64_t)(lo - seg->ts_base);
        return (d >= n) ? n : (uint32_t)d;
    }
    if (seg->ts_enc == ADB_ENC_DELTA32) {
        if (lo <= seg->ts_base) return 0;
        uint64_t d = (uint64_t)(lo - seg->ts_base);
        if (d > (uint64_t)UINT32_MAX) return n;
        uint32_t target = (uint32_t)d;
        const uint32_t* tss = seg->tss_u32;
        uint32_t l = 0, r = n;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (tss[m] < target) l = m + 1;
            else r = m;
        }
        return l;
    }
    const int64_t* tss = seg->tss;
    uint32_t l = 0, r = n;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (tss[m] < lo) l = m + 1;
        else r = m;
    }
    return l;
}

static inline uint32_t seg_ts_upper_bound(const adb_segment* seg, int64_t hi) {
    uint32_t n = seg->nrows;
    if (n == 0) return 0;
    if (seg->ts_enc == ADB_ENC_STRIDE1) {
        if (hi < seg->ts_base) return 0;
        uint64_t d = (uint64_t)(hi - seg->ts_base) + 1;
        return (d >= n) ? n : (uint32_t)d;
    }
    if (seg->ts_enc == ADB_ENC_DELTA32) {
        if (hi < seg->ts_base) return 0;
        uint64_t d = (uint64_t)(hi - seg->ts_base);
        if (d >= (uint64_t)UINT32_MAX) return n;
        uint32_t target = (uint32_t)d;
        const uint32_t* tss = seg->tss_u32;
        uint32_t l = 0, r = n;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (tss[m] <= target) l = m + 1;
            else r = m;
        }
        return l;
    }
    const int64_t* tss = seg->tss;
    uint32_t l = 0, r = n;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (tss[m] <= hi) l = m + 1;
        else r = m;
    }
    return l;
}

/* --- Builder primitives --- */

static aura_v prim_seg_builder_new(const aura_v* args, size_t nargs) {
    int64_t cap_in = 0;
    if (nargs != 1 || g_host->as_int(args[0], &cap_in) != 0 || cap_in < 0 || cap_in > 4194304)
        return fail("adb: seg_builder_new expects cap");
    uint32_t cap = (cap_in == 0) ? 16 : (uint32_t)cap_in;
    adb_builder* b = (adb_builder*)calloc(1, sizeof(adb_builder));
    if (!b) return fail("adb: oom");
    b->magic = ADB_BLD_MAGIC;
    b->cap = cap;
    b->ids = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tss = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tenants = (int32_t*)malloc(cap * sizeof(int32_t));
    b->statuses = (int32_t*)malloc(cap * sizeof(int32_t));
    b->amounts = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tag_codes = (int32_t*)malloc(cap * sizeof(int32_t));
    if (!b->ids || !b->tss || !b->tenants || !b->statuses || !b->amounts || !b->tag_codes ||
        adb_init_tag_dict(&b->tag_dict, &b->tag_lens, &b->tag_dict_len, &b->tag_dict_cap) != 0) {
        adb_bld_finalizer(b);
        return fail("adb: oom");
    }
    return g_host->make_handle(b, adb_bld_finalizer);
}

static int bld_grow(adb_builder* b, uint32_t need) {
    if (need <= b->cap) return 0;
    uint32_t ncap = b->cap ? b->cap * 2 : 16;
    while (ncap < need) ncap *= 2;
    int64_t* ids = (int64_t*)realloc(b->ids, ncap * sizeof(int64_t));
    int64_t* tss = (int64_t*)realloc(b->tss, ncap * sizeof(int64_t));
    int32_t* ten = (int32_t*)realloc(b->tenants, ncap * sizeof(int32_t));
    int32_t* sta = (int32_t*)realloc(b->statuses, ncap * sizeof(int32_t));
    int64_t* amt = (int64_t*)realloc(b->amounts, ncap * sizeof(int64_t));
    int32_t* tgc = (int32_t*)realloc(b->tag_codes, ncap * sizeof(int32_t));
    if (!ids || !tss || !ten || !sta || !amt || !tgc) return -1;
    b->ids = ids; b->tss = tss; b->tenants = ten;
    b->statuses = sta; b->amounts = amt; b->tag_codes = tgc;
    b->cap = ncap;
    return 0;
}

static aura_v prim_seg_builder_push(const aura_v* args, size_t nargs) {
    adb_builder* b;
    int64_t id, ts, tenant, status, amount;
    const char* tag = NULL;
    size_t tag_len = 0;
    if (nargs != 7 || !(b = unwrap_bld(args[0])) ||
        g_host->as_int(args[1], &id) != 0 ||
        g_host->as_int(args[2], &ts) != 0 ||
        g_host->as_int(args[3], &tenant) != 0 ||
        g_host->as_int(args[4], &status) != 0 ||
        g_host->as_int(args[5], &amount) != 0 ||
        g_host->string_data(args[6], &tag, &tag_len) != 0)
        return fail("adb: seg_builder_push bad args");
    if (bld_grow(b, b->nrows + 1) != 0)
        return fail("adb: oom");
    int32_t tc = adb_intern_tag(&b->tag_dict, &b->tag_lens, &b->tag_dict_len, &b->tag_dict_cap, tag, tag_len);
    if (tc < 0) return fail("adb: oom");
    uint32_t i = b->nrows++;
    b->ids[i] = id;
    b->tss[i] = ts;
    b->tenants[i] = (int32_t)tenant;
    b->statuses[i] = (int32_t)status;
    b->amounts[i] = amount;
    b->tag_codes[i] = tc;
    return g_host->make_int((int64_t)b->nrows);
}

static aura_v prim_seg_builder_finish(const aura_v* args, size_t nargs) {
    adb_builder* b;
    if (nargs != 1 || !(b = unwrap_bld(args[0])))
        return fail("adb: seg_builder_finish expects builder handle");
    adb_segment* seg = (adb_segment*)calloc(1, sizeof(adb_segment));
    if (!seg) return fail("adb: oom");
    seg->magic = ADB_SEG_MAGIC;
    seg->seg_fd = -1;
    seg->nrows = b->nrows;
    seg->cap = b->cap;
    seg->ids = b->ids;
    seg->tss = b->tss;
    seg->tenants = b->tenants;
    seg->statuses = b->statuses;
    seg->amounts = b->amounts;
    seg->tag_codes = b->tag_codes;
    seg->tag_dict = b->tag_dict;
    seg->tag_lens = b->tag_lens;
    seg->tag_dict_len = b->tag_dict_len;
    seg->tag_dict_cap = b->tag_dict_cap;
    /* Disarm builder so its finalizer doesn't double-free */
    b->ids = NULL; b->tss = NULL; b->tenants = NULL;
    b->statuses = NULL; b->amounts = NULL; b->tag_codes = NULL;
    b->tag_dict = NULL; b->tag_lens = NULL; b->tag_dict_len = 0;
    b->nrows = 0; b->magic = 0;
    adb_seg_compute_meta(seg);
    return g_host->make_handle(seg, adb_seg_finalizer);
}

/* --- Streaming CSV loader --- */

static inline int parse_i64(const char** pp, const char* end, int64_t* out) {
    const char* p = *pp;
    if (p >= end) return -1;
    int neg = 0;
    if (*p == '-') { neg = 1; p++; }
    if (p >= end || *p < '0' || *p > '9') return -1;
    uint64_t v = 0;
    while (p < end && *p >= '0' && *p <= '9') {
        v = v * 10u + (uint64_t)(*p - '0');
        p++;
    }
    *out = neg ? -(int64_t)v : (int64_t)v;
    *pp = p;
    return 0;
}

static adb_segment* alloc_seg_with_cap(uint32_t cap) {
    adb_segment* seg = (adb_segment*)calloc(1, sizeof(adb_segment));
    if (!seg) return NULL;
    seg->magic = ADB_SEG_MAGIC;
    seg->seg_fd = -1;
    seg->ids = (int64_t*)malloc(cap * sizeof(int64_t));
    seg->tss = (int64_t*)malloc(cap * sizeof(int64_t));
    seg->tenants = (int32_t*)malloc(cap * sizeof(int32_t));
    seg->statuses = (int32_t*)malloc(cap * sizeof(int32_t));
    seg->amounts = (int64_t*)malloc(cap * sizeof(int64_t));
    seg->tag_codes = (int32_t*)malloc(cap * sizeof(int32_t));
    if (!seg->ids || !seg->tss || !seg->tenants || !seg->statuses || !seg->amounts || !seg->tag_codes ||
        adb_init_tag_dict(&seg->tag_dict, &seg->tag_lens, &seg->tag_dict_len, &seg->tag_dict_cap) != 0) {
        adb_seg_finalizer(seg);
        return NULL;
    }
    return seg;
}

static aura_v prim_seg_load_csv(const aura_v* args, size_t nargs) {
    const char* path = NULL;
    size_t path_len = 0;
    int64_t chunk_in = 65536;
    if (nargs != 2 || g_host->string_data(args[0], &path, &path_len) != 0 ||
        g_host->as_int(args[1], &chunk_in) != 0 || chunk_in <= 0 || chunk_in > 4194304)
        return fail("adb: seg_load_csv expects (path chunk_size)");
    uint32_t chunk_sz = (uint32_t)chunk_in;
    char* path_z = (char*)malloc(path_len + 1);
    if (!path_z) return fail("adb: oom");
    memcpy(path_z, path, path_len);
    path_z[path_len] = '\0';

    FILE* fp = fopen(path_z, "rb");
    free(path_z);
    if (!fp) return fail("adb: cannot open csv");

    char* iobuf = (char*)malloc(262144);
    if (iobuf) setvbuf(fp, iobuf, _IOFBF, 262144);

    char line[1024];
    /* Skip header line if present */
    if (!fgets(line, sizeof(line), fp)) {
        fclose(fp);
        free(iobuf);
        return g_host->make_vector(NULL, 0);
    }

    size_t seg_cap = 32;
    size_t seg_cnt = 0;
    adb_segment** segs = (adb_segment**)malloc(seg_cap * sizeof(adb_segment*));
    if (!segs) {
        fclose(fp);
        free(iobuf);
        return fail("adb: oom");
    }

    adb_segment* cur = NULL;
    while (fgets(line, sizeof(line), fp)) {
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) len--;
        if (len == 0) continue;

        const char* p = line;
        const char* end = line + len;
        int64_t id, ts, tenant, status, amount;
        if (parse_i64(&p, end, &id) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &ts) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &tenant) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &status) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &amount) != 0 || p >= end || *p != ',') continue;
        p++;
        size_t tlen = (size_t)(end - p);

        if (!cur || cur->nrows >= chunk_sz) {
            if (cur) adb_seg_compute_meta(cur);
            cur = alloc_seg_with_cap(chunk_sz);
            if (!cur) {
                for (size_t k = 0; k < seg_cnt; k++) adb_seg_finalizer(segs[k]);
                free(segs);
                fclose(fp);
                free(iobuf);
                return fail("adb: oom");
            }
            if (seg_cnt >= seg_cap) {
                seg_cap *= 2;
                adb_segment** ns = (adb_segment**)realloc(segs, seg_cap * sizeof(adb_segment*));
                if (!ns) {
                    adb_seg_finalizer(cur);
                    for (size_t k = 0; k < seg_cnt; k++) adb_seg_finalizer(segs[k]);
                    free(segs);
                    fclose(fp);
                    free(iobuf);
                    return fail("adb: oom");
                }
                segs = ns;
            }
            segs[seg_cnt++] = cur;
        }
        int32_t tc = adb_intern_tag(&cur->tag_dict, &cur->tag_lens, &cur->tag_dict_len, &cur->tag_dict_cap, p, tlen);
        if (tc < 0) {
            for (size_t k = 0; k < seg_cnt; k++) adb_seg_finalizer(segs[k]);
            free(segs);
            fclose(fp);
            free(iobuf);
            return fail("adb: oom");
        }
        uint32_t idx = cur->nrows++;
        cur->ids[idx] = id;
        cur->tss[idx] = ts;
        cur->tenants[idx] = (int32_t)tenant;
        cur->statuses[idx] = (int32_t)status;
        cur->amounts[idx] = amount;
        cur->tag_codes[idx] = tc;
    }
    if (cur) adb_seg_compute_meta(cur);
    fclose(fp);
    free(iobuf);

    aura_v* handles = (aura_v*)malloc((seg_cnt > 0 ? seg_cnt : 1) * sizeof(aura_v));
    if (!handles) {
        for (size_t k = 0; k < seg_cnt; k++) adb_seg_finalizer(segs[k]);
        free(segs);
        return fail("adb: oom");
    }
    for (size_t k = 0; k < seg_cnt; k++) {
        handles[k] = g_host->make_handle(segs[k], adb_seg_finalizer);
    }
    aura_v vec = g_host->make_vector(handles, seg_cnt);
    free(handles);
    free(segs);
    return vec;
}

/* --- Segment metadata & lifecycle --- */

static aura_v prim_seg_meta(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    if (nargs != 1 || !(seg = unwrap_seg(args[0])))
        return fail("adb: seg_meta expects segment handle");
    aura_v items[17];
    items[0] = g_host->make_int((int64_t)seg->nrows);
    items[1] = g_host->make_int(seg->checksum);
    items[2] = g_host->make_int(seg->id_ordered ? 1 : 0);
    items[3] = g_host->make_int(seg->ts_ordered ? 1 : 0);
    for (int c = 0; c < 6; c++) {
        items[4 + c * 2] = g_host->make_int(seg->zm_min[c]);
        items[5 + c * 2] = g_host->make_int(seg->zm_max[c]);
    }
    items[16] = g_host->make_int((int64_t)adb_seg_bytes(seg));
    return g_host->make_vector(items, 17);
}

static aura_v prim_seg_free(const aura_v* args, size_t nargs) {
    void* p = NULL;
    if (nargs != 1 || g_host->handle_ptr(args[0], &p) != 0)
        return fail("adb: seg_free expects handle");
    if (p) {
        adb_seg_release_mem((adb_segment*)p);
    }
    return g_host->make_int(1);
}

/* --- Row / Column access --- */

static aura_v build_one_row(const adb_segment* seg, uint32_t i) {
    adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, 0x3Fu);
    aura_v cells[6];
    int32_t tc = seg_tag_at(seg, i);
    cells[0] = g_host->make_int(seg_id_at(seg, i));
    cells[1] = g_host->make_int(seg_ts_at(seg, i));
    cells[2] = g_host->make_int(seg_ten_at(seg, i));
    cells[3] = g_host->make_int(seg_st_at(seg, i));
    cells[4] = g_host->make_int(seg_amt_at(seg, i));
    cells[5] = g_host->make_string(seg->tag_dict[tc], seg->tag_lens[tc]);
    adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, 0x3Fu);
    return g_host->make_list(cells, 6);
}

static int has_make_rows_typed(void) {
    return g_host->size >= offsetof(aura_host_api, make_rows_typed) + sizeof(void*) &&
           g_host->make_rows_typed != NULL;
}

static aura_v materialize_rows(const adb_segment* seg, const uint32_t* idxs, size_t count) {
    if (count == 0) {
        return g_host->make_list(NULL, 0);
    }
    if (has_make_rows_typed()) {
        adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, 0x3Fu);
        aura_cell* cells = (aura_cell*)malloc(count * 6 * sizeof(aura_cell));
        if (!cells) { adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, 0x3Fu); return fail("adb: oom"); }
        for (size_t k = 0; k < count; k++) {
            uint32_t i = idxs[k];
            int32_t tc = seg_tag_at(seg, i);
            aura_cell* r = cells + k * 6;
            r[0].kind = AURA_CELL_INT;    r[0].len = 0; r[0].u.i = seg_id_at(seg, i);
            r[1].kind = AURA_CELL_INT;    r[1].len = 0; r[1].u.i = seg_ts_at(seg, i);
            r[2].kind = AURA_CELL_INT;    r[2].len = 0; r[2].u.i = seg_ten_at(seg, i);
            r[3].kind = AURA_CELL_INT;    r[3].len = 0; r[3].u.i = seg_st_at(seg, i);
            r[4].kind = AURA_CELL_INT;    r[4].len = 0; r[4].u.i = seg_amt_at(seg, i);
            r[5].kind = AURA_CELL_STRING; r[5].len = (uint32_t)seg->tag_lens[tc]; r[5].u.p = seg->tag_dict[tc];
        }
        aura_v rows = g_host->make_rows_typed(cells, count, 6);
        free(cells);
        adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, 0x3Fu);
        return rows;
    }
    aura_v* row_vs = (aura_v*)malloc(count * sizeof(aura_v));
    if (!row_vs) return fail("adb: oom");
    for (size_t k = 0; k < count; k++) {
        row_vs[k] = build_one_row(seg, idxs[k]);
    }
    aura_v res = g_host->make_list(row_vs, count);
    free(row_vs);
    return res;
}

static aura_v prim_seg_row_ref(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t idx = 0;
    if (nargs != 2 || !(seg = unwrap_seg(args[0])) || g_host->as_int(args[1], &idx) != 0)
        return fail("adb: seg_row_ref bad args");
    if (idx < 0 || (uint64_t)idx >= seg->nrows)
        return (aura_v)AURA_V_FALSE;
    return build_one_row(seg, (uint32_t)idx);
}

static aura_v prim_seg_col_ref(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, idx = 0;
    if (nargs != 3 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 || g_host->as_int(args[2], &idx) != 0)
        return fail("adb: seg_col_ref bad args");
    if (idx < 0 || (uint64_t)idx >= seg->nrows)
        return fail("adb: seg_col_ref out of range");
    uint32_t i = (uint32_t)idx;
    switch (col) {
        case COL_ID:     return g_host->make_int(seg_id_at(seg, i));
        case COL_TS:     return g_host->make_int(seg_ts_at(seg, i));
        case COL_TENANT: return g_host->make_int(seg_ten_at(seg, i));
        case COL_STATUS: return g_host->make_int(seg_st_at(seg, i));
        case COL_AMOUNT: return g_host->make_int(seg_amt_at(seg, i));
        case COL_TAG: {
            int32_t tc = seg_tag_at(seg, i);
            return g_host->make_string(seg->tag_dict[tc], seg->tag_lens[tc]);
        }
        default: return fail("adb: seg_col_ref bad col");
    }
}

static aura_v prim_seg_col_vec(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0;
    if (nargs != 2 || !(seg = unwrap_seg(args[0])) || g_host->as_int(args[1], &col) != 0)
        return fail("adb: seg_col_vec bad args");
    uint32_t n = seg->nrows;
    aura_v* items = (aura_v*)malloc((n > 0 ? n : 1) * sizeof(aura_v));
    if (!items) return fail("adb: oom");
    switch (col) {
        case COL_ID:     for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg_id_at(seg, i)); break;
        case COL_TS:     for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg_ts_at(seg, i)); break;
        case COL_TENANT: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg_ten_at(seg, i)); break;
        case COL_STATUS: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg_st_at(seg, i)); break;
        case COL_AMOUNT: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg_amt_at(seg, i)); break;
        case COL_TAG:
            for (uint32_t i = 0; i < n; i++) {
                int32_t tc = seg_tag_at(seg, i);
                items[i] = g_host->make_string(seg->tag_dict[tc], seg->tag_lens[tc]);
            }
            break;
        default:
            free(items);
            return fail("adb: seg_col_vec bad col");
    }
    aura_v vec = g_host->make_vector(items, n);
    free(items);
    return vec;
}

/* --- PK lookup --- */

static inline uint64_t hash_i64(int64_t x) {
    uint64_t z = (uint64_t)x + 0x9e3779b97f4a7c15ULL;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

static inline int64_t seg_find_pk_ordered(const adb_segment* seg, int64_t target) {
    uint32_t n = seg->nrows;
    if (seg->id_enc == ADB_ENC_STRIDE1) {
        if (target < seg->id_base) return -1;
        uint64_t d = (uint64_t)(target - seg->id_base);
        return (d < n) ? (int64_t)d : -1;
    }
    if (seg->id_enc == ADB_ENC_DELTA32) {
        if (target < seg->id_base) return -1;
        uint64_t d = (uint64_t)(target - seg->id_base);
        if (d > (uint64_t)UINT32_MAX) return -1;
        uint32_t t32 = (uint32_t)d;
        const uint32_t* ids = seg->ids_u32;
        uint32_t lo = 0, hi = n;
        while (lo < hi) {
            uint32_t mid = lo + ((hi - lo) >> 1);
            uint32_t v = ids[mid];
            if (v == t32) return (int64_t)mid;
            if (v < t32) lo = mid + 1;
            else hi = mid;
        }
        return -1;
    }
    const int64_t* ids = seg->ids;
    uint32_t lo = 0, hi = n;
    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) >> 1);
        int64_t v = ids[mid];
        if (v == target) return (int64_t)mid;
        if (v < target) lo = mid + 1;
        else hi = mid;
    }
    return -1;
}

static int ensure_pk_hash(adb_segment* seg) {
    if (seg->pk_cap > 0) return 0;
    adb_seg_ensure_col(seg, COL_ID);
    uint32_t cap = 16;
    while (cap < seg->nrows * 2) cap <<= 1;
    int64_t* keys = (int64_t*)calloc(cap, sizeof(int64_t));
    uint32_t* vals = (uint32_t*)calloc(cap, sizeof(uint32_t));
    if (!keys || !vals) {
        free(keys);
        free(vals);
        return -1;
    }
    uint32_t mask = cap - 1;
    for (uint32_t i = 0; i < seg->nrows; i++) {
        int64_t k = seg_id_at(seg, i);
        uint32_t slot = (uint32_t)hash_i64(k) & mask;
        while (vals[slot] != 0 && keys[slot] != k) {
            slot = (slot + 1) & mask;
        }
        keys[slot] = k;
        vals[slot] = i + 1;
    }
    seg->pk_cap = cap;
    seg->pk_keys = keys;
    seg->pk_vals = vals;
    return 0;
}

static aura_v prim_seg_find_pk(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t target = 0;
    if (nargs != 2 || !(seg = unwrap_seg(args[0])) || g_host->as_int(args[1], &target) != 0)
        return fail("adb: seg_find_pk bad args");
    uint32_t n = seg->nrows;
    if (n == 0) return g_host->make_int(-1);
    if (seg->id_ordered) {
        return g_host->make_int(seg_find_pk_ordered(seg, target));
    }
    if (ensure_pk_hash(seg) != 0) return fail("adb: oom");
    uint32_t mask = seg->pk_cap - 1;
    uint32_t slot = (uint32_t)hash_i64(target) & mask;
    while (seg->pk_vals[slot] != 0) {
        if (seg->pk_keys[slot] == target)
            return g_host->make_int((int64_t)(seg->pk_vals[slot] - 1));
        slot = (slot + 1) & mask;
    }
    return g_host->make_int(-1);
}

/* --- Column value accessor helper for tight loops --- */

static inline int64_t col_val_i64(const adb_segment* seg, int col, uint32_t i) {
    switch (col) {
        case COL_ID:     return seg_id_at(seg, i);
        case COL_TS:     return seg_ts_at(seg, i);
        case COL_TENANT: return seg_ten_at(seg, i);
        case COL_STATUS: return seg_st_at(seg, i);
        case COL_AMOUNT: return seg_amt_at(seg, i);
        case COL_TAG:    return seg_tag_at(seg, i);
        default:         return 0;
    }
}

typedef struct idx_buf {
    uint32_t* data;
    size_t len;
    size_t cap;
    uint32_t stack[256];
} idx_buf;

static inline void ib_init(idx_buf* b) {
    b->data = b->stack;
    b->len = 0;
    b->cap = 256;
}

static inline int ib_push(idx_buf* b, uint32_t v) {
    if (b->len >= b->cap) {
        size_t ncap = b->cap * 2;
        uint32_t* nd;
        if (b->data == b->stack) {
            nd = (uint32_t*)malloc(ncap * sizeof(uint32_t));
            if (!nd) return -1;
            memcpy(nd, b->stack, b->len * sizeof(uint32_t));
        } else {
            nd = (uint32_t*)realloc(b->data, ncap * sizeof(uint32_t));
            if (!nd) return -1;
        }
        b->data = nd;
        b->cap = ncap;
    }
    b->data[b->len++] = v;
    return 0;
}

static inline void ib_free(idx_buf* b) {
    if (b->data != b->stack) free(b->data);
}

static aura_v pair_rows_scanned(const adb_segment* seg, const idx_buf* b, uint32_t scanned) {
    aura_v pair[2];
    pair[0] = materialize_rows(seg, b->data, b->len);
    pair[1] = g_host->make_int((int64_t)scanned);
    return g_host->make_vector(pair, 2);
}

static aura_v pair_count_scanned(int64_t count, uint32_t scanned) {
    aura_v pair[2];
    pair[0] = g_host->make_int(count);
    pair[1] = g_host->make_int((int64_t)scanned);
    return g_host->make_vector(pair, 2);
}

/* --- Scan & Count primitives --- */

static aura_v prim_seg_scan_all(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    if (nargs != 1 || !(seg = unwrap_seg(args[0])))
        return fail("adb: seg_scan_all bad args");
    uint32_t n = seg->nrows;
    uint32_t* idxs = (uint32_t*)malloc((n > 0 ? n : 1) * sizeof(uint32_t));
    if (!idxs) return fail("adb: oom");
    for (uint32_t i = 0; i < n; i++) idxs[i] = i;
    aura_v rows = materialize_rows(seg, idxs, n);
    free(idxs);
    aura_v pair[2];
    pair[0] = rows;
    pair[1] = g_host->make_int((int64_t)n);
    return g_host->make_vector(pair, 2);
}

static aura_v prim_seg_scan_ge(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, lo = 0;
    if (nargs != 3 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 || g_host->as_int(args[2], &lo) != 0)
        return fail("adb: seg_scan_ge bad args");
    uint32_t n = seg->nrows;
    uint32_t i0 = (col == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, lo) : 0;
    idx_buf ib; ib_init(&ib);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = i0; i < n; i++) {
            if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) >= lo) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, n - i0);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_le(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, hi = 0;
    if (nargs != 3 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 || g_host->as_int(args[2], &hi) != 0)
        return fail("adb: seg_scan_le bad args");
    uint32_t n = seg->nrows;
    uint32_t i1 = (col == COL_TS && seg->ts_ordered) ? seg_ts_upper_bound(seg, hi) : n;
    idx_buf ib; ib_init(&ib);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = 0; i < i1; i++) {
            if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
        }
    } else {
        for (uint32_t i = 0; i < i1; i++) {
            if (col_val_i64(seg, (int)col, i) <= hi) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, i1);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_eq(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, val_int = 0;
    const char* s = NULL;
    size_t slen = 0;
    if (nargs != 4 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 ||
        g_host->as_int(args[2], &val_int) != 0 ||
        g_host->string_data(args[3], &s, &slen) != 0)
        return fail("adb: seg_scan_eq bad args");

    uint32_t n = seg->nrows;
    idx_buf ib; ib_init(&ib);
    if (col == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s, slen);
        if (tc >= 0) {

            for (uint32_t i = 0; i < n; i++) {
                if (seg_tag_at(seg, i) == tc) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
            }
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) {
            if (seg_ten_at(seg, i) == v) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) {
            if (seg_st_at(seg, i) == v) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) == val_int) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, n);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_range(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, lo = 0, hi = 0;
    if (nargs != 4 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 ||
        g_host->as_int(args[2], &lo) != 0 ||
        g_host->as_int(args[3], &hi) != 0)
        return fail("adb: seg_scan_range bad args");

    uint32_t n = seg->nrows;
    idx_buf ib; ib_init(&ib);
    uint32_t scanned = n;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = seg_ts_lower_bound(seg, lo);
        uint32_t i1 = seg_ts_upper_bound(seg, hi);
        scanned = i1 - i0;
        for (uint32_t i = i0; i < i1; i++) {
            if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t v = col_val_i64(seg, (int)col, i);
            if (v >= lo && v <= hi) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, scanned);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_and2_eq_eq(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, v1, c2, v2;
    const char *s1 = NULL, *s2 = NULL;
    size_t l1 = 0, l2 = 0;
    if (nargs != 7 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &v1) != 0 ||
        g_host->string_data(args[3], &s1, &l1) != 0 ||
        g_host->as_int(args[4], &c2) != 0 || g_host->as_int(args[5], &v2) != 0 ||
        g_host->string_data(args[6], &s2, &l2) != 0)
        return fail("adb: seg_scan_and2_eq_eq bad args");

    if (c1 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s1, l1);
        if (tc < 0) return pair_rows_scanned(seg, &(idx_buf){ .data = NULL, .len = 0 }, seg->nrows);
        v1 = tc;
    }
    if (c2 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s2, l2);
        if (tc < 0) return pair_rows_scanned(seg, &(idx_buf){ .data = NULL, .len = 0 }, seg->nrows);
        v2 = tc;
    }
    uint32_t n = seg->nrows;
    idx_buf ib; ib_init(&ib);
    for (uint32_t i = 0; i < n; i++) {
        if (col_val_i64(seg, (int)c1, i) == v1 && col_val_i64(seg, (int)c2, i) == v2) {
            if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, n);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_and2_eq_range(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, v1, c2, lo, hi;
    const char* s1 = NULL;
    size_t l1 = 0;
    if (nargs != 7 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &v1) != 0 ||
        g_host->string_data(args[3], &s1, &l1) != 0 ||
        g_host->as_int(args[4], &c2) != 0 || g_host->as_int(args[5], &lo) != 0 ||
        g_host->as_int(args[6], &hi) != 0)
        return fail("adb: seg_scan_and2_eq_range bad args");

    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s1, l1);
        if (tc < 0) return pair_rows_scanned(seg, &(idx_buf){ .data = NULL, .len = 0 }, n);
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_ten_at(seg, i) == tv) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_tag_at(seg, i) == tv) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            if (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, i1 - i0);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_and2_range_ge(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, lo, hi, c2, v2;
    if (nargs != 6 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &lo) != 0 ||
        g_host->as_int(args[3], &hi) != 0 || g_host->as_int(args[4], &c2) != 0 ||
        g_host->as_int(args[5], &v2) != 0)
        return fail("adb: seg_scan_and2_range_ge bad args");

    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (c1 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TS && seg->ts_ordered && c2 == COL_AMOUNT) {

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_amt_at(seg, i) >= v2) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x1 = col_val_i64(seg, (int)c1, i);
            if (x1 >= lo && x1 <= hi && col_val_i64(seg, (int)c2, i) >= v2) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, i1 - i0);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_and2_eq_ge(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, v1, c2, v2;
    const char* s1 = NULL;
    size_t l1 = 0;
    if (nargs != 6 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &v1) != 0 ||
        g_host->string_data(args[3], &s1, &l1) != 0 ||
        g_host->as_int(args[4], &c2) != 0 || g_host->as_int(args[5], &v2) != 0)
        return fail("adb: seg_scan_and2_eq_ge bad args");

    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s1, l1);
        if (tc < 0) return pair_rows_scanned(seg, &(idx_buf){ .data = NULL, .len = 0 }, n);
        v1 = tc;
    }
    uint32_t i0 = (c2 == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, v2) : 0;
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_STATUS && c2 == COL_AMOUNT) {
        int32_t sv = (int32_t)v1;


        for (uint32_t i = i0; i < n; i++) {
            if (seg_st_at(seg, i) == sv && seg_amt_at(seg, i) >= v2) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 && col_val_i64(seg, (int)c2, i) >= v2) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, n - i0);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_scan_and4(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, v1, c2, v2, c3, c4, lo4;
    const char* s3 = NULL;
    size_t l3 = 0;
    if (nargs != 9 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &v1) != 0 ||
        g_host->as_int(args[3], &c2) != 0 || g_host->as_int(args[4], &v2) != 0 ||
        g_host->as_int(args[5], &c3) != 0 || g_host->string_data(args[6], &s3, &l3) != 0 ||
        g_host->as_int(args[7], &c4) != 0 || g_host->as_int(args[8], &lo4) != 0)
        return fail("adb: seg_scan_and4 bad args");

    uint32_t n = seg->nrows;
    int64_t v3 = 0;
    if (c3 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s3, l3);
        if (tc < 0) return pair_rows_scanned(seg, &(idx_buf){ .data = NULL, .len = 0 }, n);
        v3 = tc;
    } else {
        v3 = strtoll(s3, NULL, 10);
    }
    uint32_t i0 = (c4 == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, lo4) : 0;
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TENANT && c2 == COL_STATUS && c3 == COL_TAG && c4 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1, sv = (int32_t)v2, tcv = (int32_t)v3;



        for (uint32_t i = i0; i < n; i++) {
            if (seg_ten_at(seg, i) == tv && seg_st_at(seg, i) == sv && seg_tag_at(seg, i) == tcv) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 &&
                col_val_i64(seg, (int)c2, i) == v2 &&
                col_val_i64(seg, (int)c3, i) == v3 &&
                col_val_i64(seg, (int)c4, i) >= lo4) {
                if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); }
            }
        }
    }
    aura_v res = pair_rows_scanned(seg, &ib, n - i0);
    ib_free(&ib);
    return res;
}

static aura_v prim_seg_count_eq(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, val_int = 0;
    const char* s = NULL;
    size_t slen = 0;
    if (nargs != 4 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 ||
        g_host->as_int(args[2], &val_int) != 0 ||
        g_host->string_data(args[3], &s, &slen) != 0)
        return fail("adb: seg_count_eq bad args");

    uint32_t n = seg->nrows;
    int64_t cnt = 0;
    if (col == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s, slen);
        if (tc >= 0) {

            for (uint32_t i = 0; i < n; i++) cnt += (seg_tag_at(seg, i) == tc);
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) cnt += (seg_ten_at(seg, i) == v);
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) cnt += (seg_st_at(seg, i) == v);
    } else {
        for (uint32_t i = 0; i < n; i++) cnt += (col_val_i64(seg, (int)col, i) == val_int);
    }
    return pair_count_scanned(cnt, n);
}

static aura_v prim_seg_count_range(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t col = 0, lo = 0, hi = 0;
    if (nargs != 4 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &col) != 0 ||
        g_host->as_int(args[2], &lo) != 0 ||
        g_host->as_int(args[3], &hi) != 0)
        return fail("adb: seg_count_range bad args");

    uint32_t n = seg->nrows;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = seg_ts_lower_bound(seg, lo);
        uint32_t i1 = seg_ts_upper_bound(seg, hi);
        return pair_count_scanned((int64_t)(i1 - i0), i1 - i0);
    }
    int64_t cnt = 0;
    for (uint32_t i = 0; i < n; i++) {
        int64_t v = col_val_i64(seg, (int)col, i);
        cnt += (v >= lo && v <= hi);
    }
    return pair_count_scanned(cnt, n);
}

static aura_v prim_seg_count_and2_eq_range(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t c1, v1, c2, lo, hi;
    const char* s1 = NULL;
    size_t l1 = 0;
    if (nargs != 7 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &c1) != 0 || g_host->as_int(args[2], &v1) != 0 ||
        g_host->string_data(args[3], &s1, &l1) != 0 ||
        g_host->as_int(args[4], &c2) != 0 || g_host->as_int(args[5], &lo) != 0 ||
        g_host->as_int(args[6], &hi) != 0)
        return fail("adb: seg_count_and2_eq_range bad args");

    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = adb_lookup_tag(seg, s1, l1);
        if (tc < 0) return pair_count_scanned(0, n);
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    int64_t cnt = 0;
    if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) cnt += (seg_tag_at(seg, i) == tv);
    } else if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) cnt += (seg_ten_at(seg, i) == tv);
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            cnt += (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1);
        }
    }
    return pair_count_scanned(cnt, i1 - i0);
}

static aura_v prim_seg_agg_status(const aura_v* args, size_t nargs) {
    adb_segment* seg;
    int64_t ts_lo, ts_hi, amt_lo, s1, s2;
    if (nargs != 6 || !(seg = unwrap_seg(args[0])) ||
        g_host->as_int(args[1], &ts_lo) != 0 || g_host->as_int(args[2], &ts_hi) != 0 ||
        g_host->as_int(args[3], &amt_lo) != 0 || g_host->as_int(args[4], &s1) != 0 ||
        g_host->as_int(args[5], &s2) != 0)
        return fail("adb: seg_agg_status bad args");

    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, ts_lo);
        i1 = seg_ts_upper_bound(seg, ts_hi);
    }
    int64_t c1 = 0, sum1 = 0, c2 = 0, sum2 = 0;



    int32_t st1 = (int32_t)s1, st2 = (int32_t)s2;
    if (seg->ts_ordered) {
        if (seg->st_enc == ADB_ENC_U8 && seg->amt_enc == ADB_ENC_DELTA32 && st1 >= 0 && st1 <= 255 && st2 >= 0 && st2 <= 255) {
            const uint32_t* amts = seg->amounts_u32;
            const uint8_t* sts = seg->statuses_u8;
            int64_t base = seg->amt_base;
            uint32_t thr = (amt_lo <= base) ? 0u : ((uint64_t)(amt_lo - base) > UINT32_MAX ? UINT32_MAX : (uint32_t)(amt_lo - base));
            uint8_t u1 = (uint8_t)st1, u2 = (uint8_t)st2;
            if (amt_lo <= base + (int64_t)UINT32_MAX) {
                for (uint32_t i = i0; i < i1; i++) {
                    uint32_t d = amts[i];
                    if (d >= thr) {
                        uint8_t st = sts[i];
                        if (st == u1) { c1++; sum1 += base + (int64_t)d; }
                        else if (st == u2) { c2++; sum2 += base + (int64_t)d; }
                    }
                }
            }
        } else if (seg->st_enc == ADB_ENC_U8 && seg->amt_enc == ADB_ENC_U16 && st1 >= 0 && st1 <= 255 && st2 >= 0 && st2 <= 255) {
            const uint16_t* amts = seg->amounts_u16;
            const uint8_t* sts = seg->statuses_u8;
            int64_t base = seg->amt_base;
            uint16_t thr = (amt_lo <= base) ? 0u : ((uint64_t)(amt_lo - base) > 65535u ? 65535u : (uint16_t)(amt_lo - base));
            uint8_t u1 = (uint8_t)st1, u2 = (uint8_t)st2;
            if (amt_lo <= base + 65535) {
                for (uint32_t i = i0; i < i1; i++) {
                    uint16_t d = amts[i];
                    if (d >= thr) {
                        uint8_t st = sts[i];
                        if (st == u1) { c1++; sum1 += base + (int64_t)d; }
                        else if (st == u2) { c2++; sum2 += base + (int64_t)d; }
                    }
                }
            }
        } else {
            for (uint32_t i = i0; i < i1; i++) {
                int64_t a = seg_amt_at(seg, i);
                if (a >= amt_lo) {
                    int32_t st = seg_st_at(seg, i);
                    if (st == st1) { c1++; sum1 += a; }
                    else if (st == st2) { c2++; sum2 += a; }
                }
            }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = seg_ts_at(seg, i);
            int64_t a = seg_amt_at(seg, i);
            if (t >= ts_lo && t <= ts_hi && a >= amt_lo) {
                int32_t st = seg_st_at(seg, i);
                if (st == st1) { c1++; sum1 += a; }
                else if (st == st2) { c2++; sum2 += a; }
            }
        }
    }
    aura_v out[5];
    out[0] = g_host->make_int(c1);
    out[1] = g_host->make_int(sum1);
    out[2] = g_host->make_int(c2);
    out[3] = g_host->make_int(sum2);
    out[4] = g_host->make_int((int64_t)(i1 - i0));
    return g_host->make_vector(out, 5);
}

/* --- Extension registration --- */

static void publish(void (*reg)(const aura_prim_desc*), const char* name, const char* sig,
                    uint32_t effects, uint32_t flags, aura_v (*fn)(const aura_v*, size_t)) {
    aura_prim_desc d;
    d.name = name;
    d.sig = sig;
    d.effects = effects;
    d.flags = flags;
    d.fn = fn;
    reg(&d);
}

int aura_ext_init(const aura_host_api* host, void (*reg)(const aura_prim_desc*)) {
    g_host = host;
    if (host->size < offsetof(aura_host_api, make_list) + sizeof(void*) ||
        !host->make_list || !host->make_vector || !host->make_handle || !host->handle_ptr)
        return -1;

    publish(reg, "seg_builder_new",         "(Int) -> Handle", 0, 0, prim_seg_builder_new);
    publish(reg, "seg_builder_push",        "(Handle Int Int Int Int Int String) -> Int", 0, 0, prim_seg_builder_push);
    publish(reg, "seg_builder_finish",      "(Handle) -> Handle", 0, 0, prim_seg_builder_finish);
    publish(reg, "seg_load_csv",            "(String Int) -> Vector", AURA_EXT_EFFECT_IO_READ, 0, prim_seg_load_csv);
    publish(reg, "seg_meta",                "(Handle) -> Vector", 0, 0, prim_seg_meta);
    publish(reg, "seg_free",                "(Handle) -> Int", 0, 0, prim_seg_free);
    publish(reg, "seg_row_ref",             "(Handle Int) -> Any", 0, 0, prim_seg_row_ref);
    publish(reg, "seg_col_ref",             "(Handle Int Int) -> Any", 0, 0, prim_seg_col_ref);
    publish(reg, "seg_col_vec",             "(Handle Int) -> Vector", 0, 0, prim_seg_col_vec);
    publish(reg, "seg_find_pk",             "(Handle Int) -> Int", 0, 0, prim_seg_find_pk);
    publish(reg, "seg_scan_all",            "(Handle) -> Vector", 0, 0, prim_seg_scan_all);
    publish(reg, "seg_scan_ge",             "(Handle Int Int) -> Vector", 0, 0, prim_seg_scan_ge);
    publish(reg, "seg_scan_le",             "(Handle Int Int) -> Vector", 0, 0, prim_seg_scan_le);
    publish(reg, "seg_scan_eq",             "(Handle Int Int String) -> Vector", 0, 0, prim_seg_scan_eq);
    publish(reg, "seg_scan_range",          "(Handle Int Int Int) -> Vector", 0, 0, prim_seg_scan_range);
    publish(reg, "seg_scan_and2_eq_eq",     "(Handle Int Int String Int Int String) -> Vector", 0, 0, prim_seg_scan_and2_eq_eq);
    publish(reg, "seg_scan_and2_eq_range",  "(Handle Int Int String Int Int Int) -> Vector", 0, 0, prim_seg_scan_and2_eq_range);
    publish(reg, "seg_scan_and2_range_ge",  "(Handle Int Int Int Int Int) -> Vector", 0, 0, prim_seg_scan_and2_range_ge);
    publish(reg, "seg_scan_and2_eq_ge",     "(Handle Int Int String Int Int) -> Vector", 0, 0, prim_seg_scan_and2_eq_ge);
    publish(reg, "seg_scan_and4",           "(Handle Int Int Int Int Int String Int Int) -> Vector", 0, 0, prim_seg_scan_and4);
    publish(reg, "seg_count_eq",            "(Handle Int Int String) -> Vector", 0, 0, prim_seg_count_eq);
    publish(reg, "seg_count_range",         "(Handle Int Int Int) -> Vector", 0, 0, prim_seg_count_range);
    publish(reg, "seg_count_and2_eq_range", "(Handle Int Int String Int Int Int) -> Vector", 0, 0, prim_seg_count_and2_eq_range);
    publish(reg, "seg_agg_status",          "(Handle Int Int Int Int Int) -> Vector", 0, 0, prim_seg_agg_status);
    return 0;
}

/* ============================================================================
 * Direct C ABI (for Aura std/ffi c-load + c-func + c-handle + c-view).
 * Shares 100% of the compact columnar adb_segment engine with aura_ext ABI 1.
 * ============================================================================ */

typedef struct adb_seg_list {
    adb_segment** items;
    size_t len;
} adb_seg_list;

typedef struct adb_scan_res {
    uint32_t* idxs;
    uint32_t  count;
    uint32_t  cap;
    uint32_t  scanned;
} adb_scan_res;

static adb_scan_res g_scan_res = { NULL, 0, 0, 0 };
static int64_t g_last_scanned = 0;

static void scan_res_reset(uint32_t scanned) {
    g_scan_res.count = 0;
    g_scan_res.scanned = scanned;
    g_last_scanned = (int64_t)scanned;
}

static int scan_res_push(uint32_t idx) {
    if (g_scan_res.count >= g_scan_res.cap) {
        uint32_t ncap = g_scan_res.cap ? g_scan_res.cap * 2 : 1024;
        uint32_t* nd = (uint32_t*)realloc(g_scan_res.idxs, ncap * sizeof(uint32_t));
        if (!nd) return -1;
        g_scan_res.idxs = nd;
        g_scan_res.cap = ncap;
    }
    g_scan_res.idxs[g_scan_res.count++] = idx;
    return 0;
}

int64_t adb_c_abi_version(void) { return 1; }

void* adb_c_seg_builder_new(int64_t cap_in) {
    uint32_t cap = (cap_in <= 0) ? 16 : (uint32_t)cap_in;
    adb_builder* b = (adb_builder*)calloc(1, sizeof(adb_builder));
    if (!b) return NULL;
    b->magic = ADB_BLD_MAGIC;
    b->cap = cap;
    b->ids = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tss = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tenants = (int32_t*)malloc(cap * sizeof(int32_t));
    b->statuses = (int32_t*)malloc(cap * sizeof(int32_t));
    b->amounts = (int64_t*)malloc(cap * sizeof(int64_t));
    b->tag_codes = (int32_t*)malloc(cap * sizeof(int32_t));
    if (!b->ids || !b->tss || !b->tenants || !b->statuses || !b->amounts || !b->tag_codes ||
        adb_init_tag_dict(&b->tag_dict, &b->tag_lens, &b->tag_dict_len, &b->tag_dict_cap) != 0) {
        adb_bld_finalizer(b);
        return NULL;
    }
    return b;
}

int64_t adb_c_seg_builder_push(void* bp, int64_t id, int64_t ts, int64_t tenant,
                               int64_t status, int64_t amount, const char* tag) {
    adb_builder* b = (adb_builder*)bp;
    if (!b || b->magic != ADB_BLD_MAGIC || !tag) return -1;
    if (bld_grow(b, b->nrows + 1) != 0) return -1;
    size_t tlen = strlen(tag);
    int32_t tc = adb_intern_tag(&b->tag_dict, &b->tag_lens, &b->tag_dict_len, &b->tag_dict_cap, tag, tlen);
    if (tc < 0) return -1;
    uint32_t i = b->nrows++;
    b->ids[i] = id;
    b->tss[i] = ts;
    b->tenants[i] = (int32_t)tenant;
    b->statuses[i] = (int32_t)status;
    b->amounts[i] = amount;
    b->tag_codes[i] = tc;
    return (int64_t)b->nrows;
}

void* adb_c_seg_builder_finish(void* bp) {
    adb_builder* b = (adb_builder*)bp;
    if (!b || b->magic != ADB_BLD_MAGIC) return NULL;
    adb_segment* seg = (adb_segment*)calloc(1, sizeof(adb_segment));
    if (!seg) { adb_bld_finalizer(b); return NULL; }
    seg->magic = ADB_SEG_MAGIC;
    seg->nrows = b->nrows;
    seg->ids = b->ids;
    seg->tss = b->tss;
    seg->tenants = b->tenants;
    seg->statuses = b->statuses;
    seg->amounts = b->amounts;
    seg->tag_codes = b->tag_codes;
    seg->tag_dict = b->tag_dict;
    seg->tag_lens = b->tag_lens;
    seg->tag_dict_len = b->tag_dict_len;
    seg->tag_dict_cap = b->tag_dict_cap;
    b->ids = NULL; b->tss = NULL; b->tenants = NULL;
    b->statuses = NULL; b->amounts = NULL; b->tag_codes = NULL;
    b->tag_dict = NULL; b->tag_lens = NULL; b->tag_dict_len = 0;
    b->nrows = 0; b->magic = 0;
    free(b);
    adb_seg_compute_meta(seg);
    return seg;
}

void adb_c_seg_free(void* sp) {
    adb_seg_finalizer(sp);
}

void* adb_c_seg_load_csv(const char* path, int64_t chunk_in) {
    if (!path || chunk_in <= 0 || chunk_in > 4194304) return NULL;
    uint32_t chunk_sz = (uint32_t)chunk_in;
    FILE* fp = fopen(path, "rb");
    if (!fp) return NULL;
    char* iobuf = (char*)malloc(262144);
    if (iobuf) setvbuf(fp, iobuf, _IOFBF, 262144);

    adb_seg_list* list = (adb_seg_list*)calloc(1, sizeof(adb_seg_list));
    if (!list) { fclose(fp); free(iobuf); return NULL; }

    char line[1024];
    if (!fgets(line, sizeof(line), fp)) {
        fclose(fp); free(iobuf); return list;
    }

    size_t cap = 32;
    list->items = (adb_segment**)malloc(cap * sizeof(adb_segment*));
    if (!list->items) { free(list); fclose(fp); free(iobuf); return NULL; }

    adb_segment* cur = NULL;
    while (fgets(line, sizeof(line), fp)) {
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) len--;
        if (len == 0) continue;
        const char* p = line;
        const char* end = line + len;
        int64_t id, ts, tenant, status, amount;
        if (parse_i64(&p, end, &id) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &ts) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &tenant) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &status) != 0 || p >= end || *p != ',') continue;
        p++;
        if (parse_i64(&p, end, &amount) != 0 || p >= end || *p != ',') continue;
        p++;
        size_t tlen = (size_t)(end - p);

        if (!cur || cur->nrows >= chunk_sz) {
            if (cur) adb_seg_compute_meta(cur);
            cur = alloc_seg_with_cap(chunk_sz);
            if (!cur) goto fail_csv;
            if (list->len >= cap) {
                cap *= 2;
                adb_segment** ni = (adb_segment**)realloc(list->items, cap * sizeof(adb_segment*));
                if (!ni) { adb_seg_finalizer(cur); goto fail_csv; }
                list->items = ni;
            }
            list->items[list->len++] = cur;
        }
        int32_t tc = adb_intern_tag(&cur->tag_dict, &cur->tag_lens, &cur->tag_dict_len, &cur->tag_dict_cap, p, tlen);
        if (tc < 0) goto fail_csv;
        uint32_t idx = cur->nrows++;
        cur->ids[idx] = id;
        cur->tss[idx] = ts;
        cur->tenants[idx] = (int32_t)tenant;
        cur->statuses[idx] = (int32_t)status;
        cur->amounts[idx] = amount;
        cur->tag_codes[idx] = tc;
    }
    if (cur) adb_seg_compute_meta(cur);
    fclose(fp);
    free(iobuf);
    adb_maybe_trim(1);
    return list;

fail_csv:
    for (size_t k = 0; k < list->len; k++) adb_seg_finalizer(list->items[k]);
    free(list->items);
    free(list);
    fclose(fp);
    free(iobuf);
    return NULL;
}

int64_t adb_c_seg_list_len(void* lp) {
    adb_seg_list* l = (adb_seg_list*)lp;
    return l ? (int64_t)l->len : 0;
}

void* adb_c_seg_list_take(void* lp, int64_t idx) {
    adb_seg_list* l = (adb_seg_list*)lp;
    if (!l || idx < 0 || (size_t)idx >= l->len) return NULL;
    adb_segment* s = l->items[idx];
    l->items[idx] = NULL;
    return s;
}

void adb_c_seg_list_free(void* lp) {
    adb_seg_list* l = (adb_seg_list*)lp;
    if (!l) return;
    for (size_t k = 0; k < l->len; k++) {
        if (l->items[k]) adb_seg_finalizer(l->items[k]);
    }
    free(l->items);
    free(l);
}

int64_t adb_c_seg_meta_at(void* sp, int64_t slot) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    switch (slot) {
        case 0:  return (int64_t)seg->nrows;
        case 1:  return seg->checksum;
        case 2:  return seg->id_ordered ? 1 : 0;
        case 3:  return seg->ts_ordered ? 1 : 0;
        case 16: return (int64_t)adb_seg_bytes(seg);
        default:
            if (slot >= 4 && slot < 16) {
                int c = (int)((slot - 4) / 2);
                return ((slot - 4) % 2 == 0) ? seg->zm_min[c] : seg->zm_max[c];
            }
            return 0;
    }
}

int64_t adb_c_seg_find_pk(void* sp, int64_t target) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || seg->nrows == 0) return -1;
    const uint32_t adb_pin_m_ = (1u << COL_ID);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return -1;
    if (seg->id_ordered) {
        int64_t pk_r = seg_find_pk_ordered(seg, target);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return pk_r;
    }
    if (ensure_pk_hash(seg) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
    uint32_t mask = seg->pk_cap - 1;
    uint32_t slot = (uint32_t)hash_i64(target) & mask;
    while (seg->pk_vals[slot] != 0) {
        if (seg->pk_keys[slot] == target) {
            int64_t pk_hit = (int64_t)(seg->pk_vals[slot] - 1);
            if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
            return pk_hit;
        }
        slot = (slot + 1) & mask;
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return -1;
}

int64_t adb_c_seg_col_i64(void* sp, int64_t col, int64_t idx) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || idx < 0 || (uint64_t)idx >= seg->nrows) return 0;
    const uint32_t pm = (col >= 0 && col < 6) ? (1u << (unsigned)col) : 0u;
    const int pon = seg->on_disk;
    if (adb_seg_pin_ensure_mask(seg, pm) != 0) return 0;
    int64_t v = col_val_i64(seg, (int)col, (uint32_t)idx);
    if (pon) adb_seg_unpin_mask(seg, pm);
    return v;
}

const char* adb_c_seg_row_tag(void* sp, int64_t idx) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || idx < 0 || (uint64_t)idx >= seg->nrows) return "";
    const uint32_t pm = 1u << COL_TAG;
    const int pon = seg->on_disk;
    if (adb_seg_pin_ensure_mask(seg, pm) != 0) return "";
    const char* t = seg->tag_dict[seg_tag_at(seg, (uint32_t)idx)];
    if (pon) adb_seg_unpin_mask(seg, pm);
    return t;
}

int64_t adb_c_last_scanned(void) { return g_last_scanned; }
int64_t adb_c_res_count(void) { return (int64_t)g_scan_res.count; }
int64_t adb_c_res_idx_at(int64_t k) {
    if (k < 0 || (uint64_t)k >= g_scan_res.count) return -1;
    return (int64_t)g_scan_res.idxs[(uint32_t)k];
}

int64_t adb_c_seg_scan_all(void* sp) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    scan_res_reset(n);
    for (uint32_t i = 0; i < n; i++) {
        if (scan_res_push(i) != 0) return -1;
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_eq(void* sp, int64_t col, int64_t val_int, const char* s) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    scan_res_reset(n);
    if (col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc >= 0) {

            for (uint32_t i = 0; i < n; i++) {
                if (seg_tag_at(seg, i) == tc) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
            }
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) {
            if (seg_ten_at(seg, i) == v) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) {
            if (seg_st_at(seg, i) == v) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) == val_int) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_range(void* sp, int64_t col, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return 0;
    uint32_t n = seg->nrows;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = seg_ts_lower_bound(seg, lo);
        uint32_t i1 = seg_ts_upper_bound(seg, hi);
        scan_res_reset(i1 - i0);
        for (uint32_t i = i0; i < i1; i++) {
            if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
        }
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return (int64_t)g_scan_res.count;
    }
    scan_res_reset(n);
    for (uint32_t i = 0; i < n; i++) {
        int64_t v = col_val_i64(seg, (int)col, i);
        if (v >= lo && v <= hi) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_ge(void* sp, int64_t col, int64_t lo) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return 0;
    uint32_t n = seg->nrows;
    uint32_t i0 = (col == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, lo) : 0;
    scan_res_reset(n - i0);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = i0; i < n; i++) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) >= lo) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_le(void* sp, int64_t col, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return 0;
    uint32_t n = seg->nrows;
    uint32_t i1 = (col == COL_TS && seg->ts_ordered) ? seg_ts_upper_bound(seg, hi) : n;
    scan_res_reset(i1);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = 0; i < i1; i++) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
    } else {
        for (uint32_t i = 0; i < i1; i++) {
            if (col_val_i64(seg, (int)col, i) <= hi) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_eq(void* sp, int64_t c1, int64_t v1, const char* s1,
                                  int64_t c2, int64_t v2, const char* s2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((c1) >= 0 && (c1) < 6 ? (1u << (unsigned)(c1)) : 0u) | ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    scan_res_reset(n);
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) return 0;
        v1 = tc;
    }
    if (c2 == COL_TAG) {
        int32_t tc = s2 ? adb_lookup_tag(seg, s2, strlen(s2)) : -1;
        if (tc < 0) return 0;
        v2 = tc;
    }
    for (uint32_t i = 0; i < n; i++) {
        if (col_val_i64(seg, (int)c1, i) == v1 && col_val_i64(seg, (int)c2, i) == v2) {
            if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_range(void* sp, int64_t c1, int64_t v1, const char* s1,
                                     int64_t c2, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((c1) >= 0 && (c1) < 6 ? (1u << (unsigned)(c1)) : 0u) | ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(n); return 0;}
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    scan_res_reset(i1 - i0);
    if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_ten_at(seg, i) == tv) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_tag_at(seg, i) == tv) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            if (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1) {
                if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
            }
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_range_ge(void* sp, int64_t c1, int64_t lo, int64_t hi,
                                     int64_t c2, int64_t v2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((c1) >= 0 && (c1) < 6 ? (1u << (unsigned)(c1)) : 0u) | ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return 0;
    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (c1 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    scan_res_reset(i1 - i0);
    if (c1 == COL_TS && seg->ts_ordered && c2 == COL_AMOUNT) {

        for (uint32_t i = i0; i < i1; i++) {
            if (seg_amt_at(seg, i) >= v2) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x1 = col_val_i64(seg, (int)c1, i);
            if (x1 >= lo && x1 <= hi && col_val_i64(seg, (int)c2, i) >= v2) {
                if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
            }
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_ge(void* sp, int64_t c1, int64_t v1, const char* s1,
                                  int64_t c2, int64_t v2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((c1) >= 0 && (c1) < 6 ? (1u << (unsigned)(c1)) : 0u) | ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(n); return 0;}
        v1 = tc;
    }
    uint32_t i0 = (c2 == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, v2) : 0;
    scan_res_reset(n - i0);
    if (c1 == COL_STATUS && c2 == COL_AMOUNT) {
        int32_t sv = (int32_t)v1;


        for (uint32_t i = i0; i < n; i++) {
            if (seg_st_at(seg, i) == sv && seg_amt_at(seg, i) >= v2) { if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 && col_val_i64(seg, (int)c2, i) >= v2) {
                if (scan_res_push(i) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
            }
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and4(void* sp, int64_t c1, int64_t v1, int64_t c2, int64_t v2,
                            int64_t c3, const char* s3, int64_t c4, int64_t lo4) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t pin_mask4 = (1u << (unsigned)c1) | (1u << (unsigned)c2) | (1u << (unsigned)c3) | (1u << (unsigned)c4);
    if (adb_seg_pin_ensure_mask(seg, pin_mask4) != 0) { scan_res_reset(0); return 0; }
    uint32_t n = seg->nrows;
    int64_t v3 = 0;
    if (c3 == COL_TAG) {
        int32_t tc = s3 ? adb_lookup_tag(seg, s3, strlen(s3)) : -1;
        if (tc < 0) { adb_seg_unpin_mask(seg, pin_mask4); scan_res_reset(n); return 0; }
        v3 = tc;
    } else if (s3) {
        v3 = strtoll(s3, NULL, 10);
    }
    uint32_t i0 = (c4 == COL_TS && seg->ts_ordered) ? seg_ts_lower_bound(seg, lo4) : 0;
    scan_res_reset(n - i0);
    if (c1 == COL_TENANT && c2 == COL_STATUS && c3 == COL_TAG && c4 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1, sv = (int32_t)v2, tcv = (int32_t)v3;



        if (seg->ten_enc == ADB_ENC_U16 && seg->st_enc == ADB_ENC_U8 && seg->tag_enc == ADB_ENC_U8) {
            if (tv >= 0 && tv <= 65535 && sv >= 0 && sv <= 255 && tcv >= 0 && tcv <= 255) {
                const uint16_t* tens = seg->tenants_u16;
                const uint8_t* sts = seg->statuses_u8;
                const uint8_t* tgs = seg->tags_u8;
                uint16_t ut = (uint16_t)tv;
                uint8_t us = (uint8_t)sv, ug = (uint8_t)tcv;
                for (uint32_t i = i0; i < n; i++) {
                    if (tens[i] == ut && sts[i] == us && tgs[i] == ug) {
                        if (scan_res_push(i) != 0) { adb_seg_unpin_mask(seg, pin_mask4); return -1; }
                    }
                }
            }
        } else {
            for (uint32_t i = i0; i < n; i++) {
                if (seg_ten_at(seg, i) == tv && seg_st_at(seg, i) == sv && seg_tag_at(seg, i) == tcv) {
                    if (scan_res_push(i) != 0) { adb_seg_unpin_mask(seg, pin_mask4); return -1; }
                }
            }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 &&
                col_val_i64(seg, (int)c2, i) == v2 &&
                col_val_i64(seg, (int)c3, i) == v3 &&
                col_val_i64(seg, (int)c4, i) >= lo4) {
                if (scan_res_push(i) != 0) { adb_seg_unpin_mask(seg, pin_mask4); return -1; }
            }
        }
    }
    adb_seg_unpin_mask(seg, pin_mask4);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_count_eq(void* sp, int64_t col, int64_t val_int, const char* s) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    g_last_scanned = (int64_t)n;
    int64_t cnt = 0;
    if (col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc >= 0) {

            for (uint32_t i = 0; i < n; i++) cnt += (seg_tag_at(seg, i) == tc);
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) cnt += (seg_ten_at(seg, i) == v);
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;

        for (uint32_t i = 0; i < n; i++) cnt += (seg_st_at(seg, i) == v);
    } else {
        for (uint32_t i = 0; i < n; i++) cnt += (col_val_i64(seg, (int)col, i) == val_int);
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return cnt;
}

int64_t adb_c_seg_count_range(void* sp, int64_t col, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((col) >= 0 && (col) < 6 ? (1u << (unsigned)(col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return 0;
    uint32_t n = seg->nrows;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = seg_ts_lower_bound(seg, lo);
        uint32_t i1 = seg_ts_upper_bound(seg, hi);
        g_last_scanned = (int64_t)(i1 - i0);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return (int64_t)(i1 - i0);
    }
    g_last_scanned = (int64_t)n;
    int64_t cnt = 0;
    for (uint32_t i = 0; i < n; i++) {
        int64_t v = col_val_i64(seg, (int)col, i);
        cnt += (v >= lo && v <= hi);
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return cnt;
}

int64_t adb_c_seg_count_and2_eq_range(void* sp, int64_t c1, int64_t v1, const char* s1,
                                      int64_t c2, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    const uint32_t adb_pin_m_ = ((c1) >= 0 && (c1) < 6 ? (1u << (unsigned)(c1)) : 0u) | ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { g_last_scanned = (int64_t)n; return 0;}
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, lo);
        i1 = seg_ts_upper_bound(seg, hi);
    }
    g_last_scanned = (int64_t)(i1 - i0);
    int64_t cnt = 0;
    if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) cnt += (seg_tag_at(seg, i) == tv);
    } else if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;

        for (uint32_t i = i0; i < i1; i++) cnt += (seg_ten_at(seg, i) == tv);
    } else if (c1 == COL_STATUS && c2 == COL_AMOUNT) {
        /* Direct column arrays: avoids two switch-based column lookups per row on
         * segments that have no amount crack (e.g. older segments in Phase 4). */


        const int32_t sv = (int32_t)v1;
        for (uint32_t i = i0; i < i1; i++) {
            int64_t a = seg_amt_at(seg, i);
            cnt += (a >= lo && a <= hi && seg_st_at(seg, i) == sv);
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            cnt += (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1);
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return cnt;
}

static int64_t g_agg_out[5] = {0, 0, 0, 0, 0};

int64_t adb_c_seg_agg_status(void* sp, int64_t ts_lo, int64_t ts_hi,
                             int64_t amt_lo, int64_t s1, int64_t s2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) {
        memset(g_agg_out, 0, sizeof(g_agg_out));
        return 0;
    }
    const uint32_t agg_m = (1u << COL_TS) | (1u << COL_AMOUNT) | (1u << COL_STATUS);
    adb_seg_pin_ensure_mask(seg, agg_m);
    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (seg->ts_ordered) {
        i0 = seg_ts_lower_bound(seg, ts_lo);
        i1 = seg_ts_upper_bound(seg, ts_hi);
    }
    int64_t c1 = 0, sum1 = 0, c2 = 0, sum2 = 0;



    int32_t st1 = (int32_t)s1, st2 = (int32_t)s2;
    if (seg->ts_ordered) {
        if (seg->st_enc == ADB_ENC_U8 && seg->amt_enc == ADB_ENC_DELTA32 && st1 >= 0 && st1 <= 255 && st2 >= 0 && st2 <= 255) {
            const uint32_t* amts = seg->amounts_u32;
            const uint8_t* sts = seg->statuses_u8;
            int64_t base = seg->amt_base;
            uint32_t thr = (amt_lo <= base) ? 0u : ((uint64_t)(amt_lo - base) > UINT32_MAX ? UINT32_MAX : (uint32_t)(amt_lo - base));
            uint8_t u1 = (uint8_t)st1, u2 = (uint8_t)st2;
            if (amt_lo <= base + (int64_t)UINT32_MAX) {
                for (uint32_t i = i0; i < i1; i++) {
                    uint32_t d = amts[i];
                    if (d >= thr) {
                        uint8_t st = sts[i];
                        if (st == u1) { c1++; sum1 += base + (int64_t)d; }
                        else if (st == u2) { c2++; sum2 += base + (int64_t)d; }
                    }
                }
            }
        } else if (seg->st_enc == ADB_ENC_U8 && seg->amt_enc == ADB_ENC_U16 && st1 >= 0 && st1 <= 255 && st2 >= 0 && st2 <= 255) {
            const uint16_t* amts = seg->amounts_u16;
            const uint8_t* sts = seg->statuses_u8;
            int64_t base = seg->amt_base;
            uint16_t thr = (amt_lo <= base) ? 0u : ((uint64_t)(amt_lo - base) > 65535u ? 65535u : (uint16_t)(amt_lo - base));
            uint8_t u1 = (uint8_t)st1, u2 = (uint8_t)st2;
            if (amt_lo <= base + 65535) {
                for (uint32_t i = i0; i < i1; i++) {
                    uint16_t d = amts[i];
                    if (d >= thr) {
                        uint8_t st = sts[i];
                        if (st == u1) { c1++; sum1 += base + (int64_t)d; }
                        else if (st == u2) { c2++; sum2 += base + (int64_t)d; }
                    }
                }
            }
        } else {
            for (uint32_t i = i0; i < i1; i++) {
                int64_t a = seg_amt_at(seg, i);
                if (a >= amt_lo) {
                    int32_t st = seg_st_at(seg, i);
                    if (st == st1) { c1++; sum1 += a; }
                    else if (st == st2) { c2++; sum2 += a; }
                }
            }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = seg_ts_at(seg, i);
            int64_t a = seg_amt_at(seg, i);
            if (t >= ts_lo && t <= ts_hi && a >= amt_lo) {
                int32_t st = seg_st_at(seg, i);
                if (st == st1) { c1++; sum1 += a; }
                else if (st == st2) { c2++; sum2 += a; }
            }
        }
    }
    g_agg_out[0] = c1;
    g_agg_out[1] = sum1;
    g_agg_out[2] = c2;
    g_agg_out[3] = sum2;
    adb_seg_unpin_mask(seg, agg_m);
    g_agg_out[4] = (int64_t)(i1 - i0);
    return 1;
}

int64_t adb_c_agg_out_at(int64_t k) {
    if (k < 0 || k >= 5) return 0;
    return g_agg_out[k];
}


/* ============================================================================
 * v2-3 Native Local Indexes (Hash/Inverted CSR, Ordered, Database Cracking)
 * Exact C heap byte accounting + deterministic free for 20% hard budget GC.
 * ============================================================================ */

#define ADB_HIDX_MAGIC  0x41444248u /* 'ADBH' */
#define ADB_CRACK_MAGIC 0x41444243u /* 'ADBC' */
#define ADB_ORD_MAGIC   0x4144424Fu /* 'ADBO' */

typedef struct adb_hash_index {
    uint32_t  magic;
    int       col;
    uint32_t  nrows;
    uint32_t  nkeys;
    uint32_t  ht_cap;
    int       use_u16;
    int64_t*  ht_keys;
    uint32_t* ht_offsets; /* UINT32_MAX = empty slot */
    uint32_t* ht_counts;
    uint32_t* postings;   /* ascending row indices per key (nrows > 65536) */
    uint16_t* postings16; /* compact 16-bit row indices (nrows <= 65536) */
    size_t    bytes_used;
} adb_hash_index;

static inline uint32_t hidx_post_at(const adb_hash_index* h, uint32_t off, uint32_t k) {
    return h->use_u16 ? (uint32_t)h->postings16[off + k] : h->postings[off + k];
}

typedef struct adb_crack_bound {
    int64_t  val;
    uint32_t pos;
} adb_crack_bound;

#define ADB_CDF_KNOTS  64
#define ADB_ST_BLOCK   256
#define ADB_ST_CLASSES 8

typedef struct adb_crack_index {
    uint32_t         magic;
    int              col;
    uint32_t         nrows;
    int              use_u16;
    uint32_t*        perm;
    uint16_t*        perm16;
    adb_crack_bound* bounds;
    uint32_t         nbounds;
    uint32_t         bcap;
    size_t           bytes_used;
    /* status of perm[j] (0..255, 255 = other), kept in perm order so a cracked
     * amount range can be filtered by status with a sequential scan. */
    uint8_t*         st_by_perm;
    int              sorted;
    /* Learned piecewise-linear CDF model (RadixSpline/PGM-style bounded-error
     * position predictor) + coarse 256-row block status prefix-sum summary. */
    int              cdf_ready;
    int64_t          cdf_min;
    int64_t          cdf_max;
    uint32_t         cdf_pos[ADB_CDF_KNOTS + 1];
    uint32_t         cdf_max_err;
    uint16_t*        st_prefix;
    uint32_t         st_nblocks;
    /* Background sort & model-fit publishes replacement arrays atomically. */
    uint32_t*        pending_perm;
    uint16_t*        pending_perm16;
    uint8_t*         pending_st;
    uint16_t*        pending_st_prefix;
    uint32_t         pending_st_nblocks;
    int              pending_cdf_ready;
    int64_t          pending_cdf_min;
    int64_t          pending_cdf_max;
    uint32_t         pending_cdf_pos[ADB_CDF_KNOTS + 1];
    uint32_t         pending_cdf_max_err;
    int              sort_state; /* 0 idle, 1 queued/running, 2 ready, 3 published */
    const void*      sort_seg;
    struct adb_crack_index* sort_next;
} adb_crack_index;

typedef struct adb_ord_index {
    uint32_t  magic;
    int       col;
    uint32_t  nrows;
    uint32_t* perm; /* row indices sorted by col value ascending */
    size_t    bytes_used;
} adb_ord_index;

/* --- Hash / Inverted CSR Index --- */

void adb_c_hidx_free(void* p) {
    adb_hash_index* h = (adb_hash_index*)p;
    if (!h) return;
    if (h->magic == ADB_HIDX_MAGIC) {
        free(h->ht_keys);
        free(h->ht_offsets);
        free(h->ht_counts);
        free(h->postings);
        free(h->postings16);
        h->magic = 0;
    }
    free(h);
    adb_maybe_trim(0);
}

void* adb_c_hidx_build(void* sp, int64_t col_in) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || col_in < 0 || col_in > 5) return NULL;
    const uint32_t adb_pin_m_ = ((col_in) >= 0 && (col_in) < 6 ? (1u << (unsigned)(col_in)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return NULL;
    int col = (int)col_in;
    uint32_t n = seg->nrows;

    adb_hash_index* idx = (adb_hash_index*)calloc(1, sizeof(adb_hash_index));
    if (!idx) return NULL;
    idx->magic = ADB_HIDX_MAGIC;
    idx->col = col;
    idx->nrows = n;

    if (n == 0) {
        idx->bytes_used = sizeof(adb_hash_index);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return idx;
    }

    /* Pass 1: count distinct keys and per-key frequencies using open-addressing table */
    uint32_t cap = 64;
    int64_t* keys = (int64_t*)malloc(cap * sizeof(int64_t));
    uint32_t* cnts = (uint32_t*)calloc(cap, sizeof(uint32_t));
    uint8_t* used = (uint8_t*)calloc(cap, sizeof(uint8_t));
    if (!keys || !cnts || !used) {
        free(keys); free(cnts); free(used); free(idx);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return NULL;
    }

    uint32_t nkeys = 0;
    for (uint32_t i = 0; i < n; i++) {
        int64_t k = col_val_i64(seg, col, i);
        if (nkeys * 2 >= cap) {
            uint32_t ncap = cap * 2;
            int64_t* nk = (int64_t*)malloc(ncap * sizeof(int64_t));
            uint32_t* nc = (uint32_t*)calloc(ncap, sizeof(uint32_t));
            uint8_t* nu = (uint8_t*)calloc(ncap, sizeof(uint8_t));
            if (!nk || !nc || !nu) {
                free(nk); free(nc); free(nu);
                free(keys); free(cnts); free(used); free(idx);
                if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
                return NULL;
            }
            uint32_t nmask = ncap - 1;
            for (uint32_t s = 0; s < cap; s++) {
                if (used[s]) {
                    uint32_t ns = (uint32_t)hash_i64(keys[s]) & nmask;
                    while (nu[ns]) ns = (ns + 1) & nmask;
                    nu[ns] = 1;
                    nk[ns] = keys[s];
                    nc[ns] = cnts[s];
                }
            }
            free(keys); free(cnts); free(used);
            keys = nk; cnts = nc; used = nu; cap = ncap;
        }
        uint32_t mask = cap - 1;
        uint32_t s = (uint32_t)hash_i64(k) & mask;
        while (used[s] && keys[s] != k) s = (s + 1) & mask;
        if (!used[s]) {
            used[s] = 1;
            keys[s] = k;
            cnts[s] = 1;
            nkeys++;
        } else {
            cnts[s]++;
        }
    }

    uint32_t* offsets = (uint32_t*)malloc(cap * sizeof(uint32_t));
    uint32_t* cursors = (uint32_t*)malloc(cap * sizeof(uint32_t));
    int use_u16 = (n <= 65536u);
    uint32_t* postings = use_u16 ? NULL : (uint32_t*)malloc(n * sizeof(uint32_t));
    uint16_t* postings16 = use_u16 ? (uint16_t*)malloc(n * sizeof(uint16_t)) : NULL;
    if (!offsets || !cursors || (!use_u16 && !postings) || (use_u16 && !postings16)) {
        free(offsets); free(cursors); free(postings); free(postings16);
        free(keys); free(cnts); free(used); free(idx);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return NULL;
    }

    uint32_t cur_off = 0;
    for (uint32_t s = 0; s < cap; s++) {
        if (used[s]) {
            offsets[s] = cur_off;
            cursors[s] = cur_off;
            cur_off += cnts[s];
        } else {
            offsets[s] = UINT32_MAX;
            cursors[s] = 0;
        }
    }
    free(used);

    /* Pass 2: scatter ascending row indices into CSR postings */
    uint32_t mask = cap - 1;
    if (use_u16) {
        for (uint32_t i = 0; i < n; i++) {
            int64_t k = col_val_i64(seg, col, i);
            uint32_t s = (uint32_t)hash_i64(k) & mask;
            while (offsets[s] != UINT32_MAX && keys[s] != k) s = (s + 1) & mask;
            postings16[cursors[s]++] = (uint16_t)i;
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t k = col_val_i64(seg, col, i);
            uint32_t s = (uint32_t)hash_i64(k) & mask;
            while (offsets[s] != UINT32_MAX && keys[s] != k) s = (s + 1) & mask;
            postings[cursors[s]++] = i;
        }
    }
    free(cursors);

    idx->nkeys = nkeys;
    idx->ht_cap = cap;
    idx->use_u16 = use_u16;
    idx->ht_keys = keys;
    idx->ht_offsets = offsets;
    idx->ht_counts = cnts;
    idx->postings = postings;
    idx->postings16 = postings16;
    idx->bytes_used = sizeof(adb_hash_index) +
                      (size_t)n * (use_u16 ? sizeof(uint16_t) : sizeof(uint32_t)) +
                      (size_t)cap * (sizeof(int64_t) + sizeof(uint32_t) * 2);
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return idx;
}

int64_t adb_c_hidx_bytes(void* p) {
    adb_hash_index* h = (adb_hash_index*)p;
    return (h && h->magic == ADB_HIDX_MAGIC) ? (int64_t)h->bytes_used : 0;
}

static inline int hidx_find_slot(const adb_hash_index* h, int64_t key, uint32_t* out_off, uint32_t* out_cnt) {
    if (!h || h->ht_cap == 0) return 0;
    uint32_t mask = h->ht_cap - 1;
    uint32_t s = (uint32_t)hash_i64(key) & mask;
    while (h->ht_offsets[s] != UINT32_MAX) {
        if (h->ht_keys[s] == key) {
            *out_off = h->ht_offsets[s];
            *out_cnt = h->ht_counts[s];
            return 1;
        }
        s = (s + 1) & mask;
    }
    return 0;
}

int64_t adb_c_hidx_lookup_eq(void* hp, void* sp, int64_t val_int, const char* s) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0);
        return 0;
    }
    int64_t key = val_int;
    if (h->col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0; }
        key = tc;
    }
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, key, &off, &cnt)) {
        scan_res_reset(0);
        return 0;
    }
    scan_res_reset(cnt);

    for (uint32_t i = 0; i < cnt; i++) {
        if (scan_res_push(hidx_post_at(h, off, i)) != 0) return -1;
    }
    return (int64_t)cnt;
}

/* O(log |posting|) eq + ts-range lookup using CSR postings on ts-ordered segments */
int64_t adb_c_hidx_lookup_eq_range(void* hp, void* sp, int64_t val_int, const char* s,
                                   int64_t range_col, int64_t lo, int64_t hi) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    const uint32_t adb_pin_m_ = ((range_col) >= 0 && (range_col) < 6 ? (1u << (unsigned)(range_col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return 0;
    }
    int64_t key = val_int;
    if (h->col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0;}
        key = tc;
    }
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, key, &off, &cnt)) {
        scan_res_reset(0);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return 0;
    }

    if (range_col == COL_TS && seg->ts_ordered) {

        /* Binary search lower/upper bound on seg_ts_at(seg, hidx_post_at(h, off, k)) */
        uint32_t l = 0, r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) < lo) l = m + 1;
            else r = m;
        }
        uint32_t i0 = l;
        l = i0; r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) <= hi) l = m + 1;
            else r = m;
        }
        uint32_t i1 = l;
        scan_res_reset(i1 - i0);
        for (uint32_t k = i0; k < i1; k++) {
            if (scan_res_push(hidx_post_at(h, off, k)) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
        }
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return (int64_t)(i1 - i0);
    }
    scan_res_reset(cnt);
    for (uint32_t k = 0; k < cnt; k++) {
        uint32_t ri = hidx_post_at(h, off, k);
        int64_t v = col_val_i64(seg, (int)range_col, ri);
        if (v >= lo && v <= hi) {
            if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

/* Count-only eq + range using CSR postings (zero result materialization) */
int64_t adb_c_hidx_count_eq_range(void* hp, void* sp, int64_t val_int, const char* s,
                                  int64_t range_col, int64_t lo, int64_t hi) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    const uint32_t adb_pin_m_ = ((range_col) >= 0 && (range_col) < 6 ? (1u << (unsigned)(range_col)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        g_last_scanned = 0;
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return 0;
    }
    int64_t key = val_int;
    if (h->col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc < 0) { g_last_scanned = 0; return 0;}
        key = tc;
    }
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, key, &off, &cnt)) {
        g_last_scanned = 0;
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return 0;
    }

    if (range_col == COL_TS && seg->ts_ordered) {

        uint32_t l = 0, r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) < lo) l = m + 1;
            else r = m;
        }
        uint32_t i0 = l;
        l = i0; r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) <= hi) l = m + 1;
            else r = m;
        }
        uint32_t i1 = l;
        g_last_scanned = (int64_t)(i1 - i0);
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return (int64_t)(i1 - i0);
    }
    g_last_scanned = (int64_t)cnt;
    int64_t out = 0;
    for (uint32_t k = 0; k < cnt; k++) {
        int64_t v = col_val_i64(seg, (int)range_col, hidx_post_at(h, off, k));
        out += (v >= lo && v <= hi);
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return out;
}

/* Two-index sorted CSR posting intersection (+ optional residual filter for eq+eq or and4) */
int64_t adb_c_hidx_intersect2(void* hp1, void* hp2, void* sp,
                              int64_t v1, const char* s1,
                              int64_t v2, const char* s2) {
    adb_hash_index* h1 = (adb_hash_index*)hp1;
    adb_hash_index* h2 = (adb_hash_index*)hp2;
    adb_segment* seg = (adb_segment*)sp;
    if (!h1 || h1->magic != ADB_HIDX_MAGIC || !h2 || h2->magic != ADB_HIDX_MAGIC ||
        !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0);
        return 0;
    }
    int64_t k1 = v1, k2 = v2;
    if (h1->col == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0; }
        k1 = tc;
    }
    if (h2->col == COL_TAG) {
        int32_t tc = s2 ? adb_lookup_tag(seg, s2, strlen(s2)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0; }
        k2 = tc;
    }
    uint32_t o1 = 0, c1 = 0, o2 = 0, c2 = 0;
    if (!hidx_find_slot(h1, k1, &o1, &c1) || !hidx_find_slot(h2, k2, &o2, &c2)) {
        scan_res_reset(0);
        return 0;
    }
    uint32_t i = 0, j = 0;
    scan_res_reset(c1 < c2 ? c1 : c2);
    while (i < c1 && j < c2) {
        uint32_t va = hidx_post_at(h1, o1, i), vb = hidx_post_at(h2, o2, j);
        if (va == vb) {
            if (scan_res_push(va) != 0) return -1;
            i++; j++;
        } else if (va < vb) {
            i++;
        } else {
            j++;
        }
    }
    g_scan_res.scanned = g_scan_res.count;
    g_last_scanned = (int64_t)g_scan_res.count;
    return (int64_t)g_scan_res.count;
}

/* --- Native Database Cracking Index (4 B/row compact uint32_t perm) --- */

static int cmp_u32(const void* a, const void* b) {
    uint32_t x = *(const uint32_t*)a;
    uint32_t y = *(const uint32_t*)b;
    return (x > y) - (x < y);
}

static inline uint32_t crack_perm_at(const adb_crack_index* c, uint32_t i) {
    return c->use_u16 ? (uint32_t)c->perm16[i] : c->perm[i];
}

static inline size_t crack_calc_bytes(const adb_crack_index* c) {
    size_t b = sizeof(adb_crack_index) + (size_t)c->nrows * (c->use_u16 ? sizeof(uint16_t) : sizeof(uint32_t)) +
               (size_t)c->bcap * sizeof(adb_crack_bound);
    if (c->st_by_perm) b += (size_t)c->nrows;
    if (c->st_prefix) b += (size_t)(c->st_nblocks + 1) * ADB_ST_CLASSES * sizeof(uint16_t);
    return b;
}

void adb_c_crack_free(void* p) {
    adb_crack_index* c = (adb_crack_index*)p;
    if (!c) return;
    if (c->magic == ADB_CRACK_MAGIC) {
        while (__atomic_load_n(&c->sort_state, __ATOMIC_ACQUIRE) == 1) {
            sched_yield();
        }
        free(c->perm);
        free(c->perm16);
        free(c->pending_perm);
        free(c->pending_perm16);
        free(c->bounds);
        free(c->st_by_perm);
        free(c->pending_st);
        free(c->st_prefix);
        free(c->pending_st_prefix);
        c->magic = 0;
    }
    free(c);
    adb_maybe_trim(0);
}

static pthread_mutex_t g_sort_mu = PTHREAD_MUTEX_INITIALIZER;
static adb_crack_index* g_sort_head = NULL;
static adb_crack_index* g_sort_tail = NULL;
static pthread_cond_t g_sort_cv = PTHREAD_COND_INITIALIZER;
static pthread_t g_sort_worker;
static int g_sort_worker_started = 0;
static int g_sort_stop = 0;

/* Monotonic piecewise-linear CDF predictor (exact same arithmetic in fit & query). */
static inline uint32_t crack_cdf_predict(int64_t val, int64_t mn, int64_t mx,
                                         const uint32_t* cdf_pos, uint32_t n) {
    if (val <= mn) return 0;
    if (val >= mx) return n;
    uint64_t span = (uint64_t)(mx - mn);
    uint64_t rel = (uint64_t)(val - mn);
    uint64_t scaled = rel * ADB_CDF_KNOTS;
    uint32_t k = (uint32_t)(scaled / span);
    if (k >= ADB_CDF_KNOTS) k = ADB_CDF_KNOTS - 1;
    uint64_t rem = scaled - (uint64_t)k * span;
    uint32_t p0 = cdf_pos[k];
    uint32_t p1 = cdf_pos[k + 1];
    return p0 + (uint32_t)(((uint64_t)(p1 - p0) * rem) / span);
}

static void crack_fit_cdf_and_prefix(const adb_segment* seg, const uint32_t* perm,
                                     uint32_t n, uint8_t* st_out,
                                     int* out_cdf_ready, int64_t* out_mn, int64_t* out_mx,
                                     uint32_t* out_cdf_pos, uint32_t* out_max_err,
                                     uint16_t** out_st_prefix, uint32_t* out_st_nblocks) {
    *out_cdf_ready = 0;
    *out_st_prefix = NULL;
    *out_st_nblocks = 0;
    if (!seg  || n < 2) return;


    /* 1. Populate st_by_perm and coarse 256-row block status prefix sums. */
    if (st_out) {
        uint32_t nb = (n <= 65535) ? ((n + ADB_ST_BLOCK - 1) / ADB_ST_BLOCK) : 0;
        uint16_t* pfx = nb ? (uint16_t*)calloc((size_t)(nb + 1) * ADB_ST_CLASSES, sizeof(uint16_t)) : NULL;
        uint16_t acc[ADB_ST_CLASSES] = {0};
        for (uint32_t i = 0; i < n; i++) {
            int32_t st = seg_st_at(seg, perm[i]);
            st_out[i] = (st >= 0 && st < 255) ? (uint8_t)st : 255;
            if (pfx) {
                if (st >= 0 && st < ADB_ST_CLASSES) acc[st]++;
                if (((i + 1) & (ADB_ST_BLOCK - 1)) == 0 || i + 1 == n) {
                    uint32_t b = (i + ADB_ST_BLOCK) / ADB_ST_BLOCK;
                    memcpy(pfx + (size_t)b * ADB_ST_CLASSES, acc, sizeof(acc));
                }
            }
        }
        if (pfx) {
            *out_st_prefix = pfx;
            *out_st_nblocks = nb;
        }
    }

    /* 2. Fit 64-knot piecewise-linear CDF model and exact max prediction error. */
    int64_t mn = seg_amt_at(seg, perm[0]);
    int64_t mx = seg_amt_at(seg, perm[n - 1]);
    if (mx > mn) {
        uint64_t span = (uint64_t)(mx - mn);
        out_cdf_pos[0] = 0;
        uint32_t pos = 0;
        for (uint32_t k = 1; k < ADB_CDF_KNOTS; k++) {
            int64_t kv = mn + (int64_t)(((uint64_t)k * span) / ADB_CDF_KNOTS);
            while (pos < n && seg_amt_at(seg, perm[pos]) < kv) pos++;
            out_cdf_pos[k] = pos;
        }
        out_cdf_pos[ADB_CDF_KNOTS] = n;
        uint32_t merr = 0;
        for (uint32_t i = 0; i < n; i++) {
            uint32_t pred = crack_cdf_predict(seg_amt_at(seg, perm[i]), mn, mx, out_cdf_pos, n);
            uint32_t err = (i >= pred) ? (i - pred) : (pred - i);
            if (err > merr) merr = err;
        }
        *out_mn = mn;
        *out_mx = mx;
        *out_max_err = merr;
        *out_cdf_ready = 1;
    }
}

static int crack_sort_amount_to_buf(const adb_segment* seg, uint32_t n, uint32_t* perm_out) {
    if (!seg  || n < 2) return 0;

    int64_t mn = seg_amt_at(seg, 0), mx = seg_amt_at(seg, 0);
    for (uint32_t i = 1; i < n; i++) {
        if (seg_amt_at(seg, i) < mn) mn = seg_amt_at(seg, i);
        if (seg_amt_at(seg, i) > mx) mx = seg_amt_at(seg, i);
    }
    uint64_t range = (uint64_t)(mx - mn);
    if (range <= 1000000ULL) {
        uint32_t span = (uint32_t)range + 1;
        uint32_t* count = (uint32_t*)calloc(span, sizeof(uint32_t));
        if (!count) return 0;
        for (uint32_t i = 0; i < n; i++) count[(uint32_t)(seg_amt_at(seg, i) - mn)]++;
        uint32_t sum = 0;
        for (uint32_t b = 0; b < span; b++) {
            uint32_t c0 = count[b];
            count[b] = sum;
            sum += c0;
        }
        for (uint32_t i = 0; i < n; i++) perm_out[count[(uint32_t)(seg_amt_at(seg, i) - mn)]++] = i;
        free(count);
        return 1;
    }
    /* Fallback: 4-pass 16-bit radix sort for arbitrary int64 ranges */
    uint32_t* tmp = (uint32_t*)malloc((size_t)n * sizeof(uint32_t));
    if (!tmp) return 0;
    for (uint32_t i = 0; i < n; i++) perm_out[i] = i;
    uint32_t* src = perm_out;
    uint32_t* dst = tmp;
    for (int pass = 0; pass < 4; pass++) {
        uint32_t* count = (uint32_t*)calloc(65536, sizeof(uint32_t));
        if (!count) { free(tmp); return 0; }
        int shift = pass * 16;
        for (uint32_t i = 0; i < n; i++) {
            uint64_t key = ((uint64_t)seg_amt_at(seg, src[i])) ^ 0x8000000000000000ULL;
            count[(key >> shift) & 65535]++;
        }
        uint32_t sum = 0;
        for (uint32_t b = 0; b < 65536; b++) {
            uint32_t c0 = count[b];
            count[b] = sum;
            sum += c0;
        }
        for (uint32_t i = 0; i < n; i++) {
            uint64_t key = ((uint64_t)seg_amt_at(seg, src[i])) ^ 0x8000000000000000ULL;
            dst[count[(key >> shift) & 65535]++] = src[i];
        }
        free(count);
        uint32_t* sw = src; src = dst; dst = sw;
    }
    if (src != perm_out) memcpy(perm_out, src, (size_t)n * sizeof(uint32_t));
    free(tmp);
    return 1;
}

static void* crack_sort_worker_main(void* arg) {
    (void)arg;
    /* Keep sorting & CDF fitting off the query thread's CPU share. */
    setpriority(PRIO_PROCESS, (id_t)syscall(SYS_gettid), 10);
    for (;;) {
        pthread_mutex_lock(&g_sort_mu);
        while (!g_sort_head && !g_sort_stop) pthread_cond_wait(&g_sort_cv, &g_sort_mu);
        if (g_sort_stop && !g_sort_head) {
            pthread_mutex_unlock(&g_sort_mu);
            break;
        }
        adb_crack_index* c = g_sort_head;
        g_sort_head = c->sort_next;
        if (!g_sort_head) g_sort_tail = NULL;
        c->sort_next = NULL;
        pthread_mutex_unlock(&g_sort_mu);

        adb_segment* seg = (adb_segment*)(uintptr_t)c->sort_seg;
        uint32_t n = c->nrows;
        uint32_t sort_mask = (1u << COL_AMOUNT) | (c->st_by_perm ? (1u << COL_STATUS) : 0u);
        uint32_t* perm = (uint32_t*)malloc((size_t)(n ? n : 1) * sizeof(uint32_t));
        uint8_t* st = NULL;
        if (c->st_by_perm) st = (uint8_t*)malloc(n ? n : 1);
        if (perm && (!c->st_by_perm || st) && crack_sort_amount_to_buf(seg, n, perm)) {
            uint16_t* pfx = NULL;
            uint32_t nb = 0;
            crack_fit_cdf_and_prefix(seg, perm, n, st,
                                     &c->pending_cdf_ready, &c->pending_cdf_min, &c->pending_cdf_max,
                                     c->pending_cdf_pos, &c->pending_cdf_max_err,
                                     &pfx, &nb);
            if (c->use_u16) {
                uint16_t* p16 = (uint16_t*)malloc((size_t)(n ? n : 1) * sizeof(uint16_t));
                if (p16) {
                    for (uint32_t i = 0; i < n; i++) p16[i] = (uint16_t)perm[i];
                    free(perm);
                    c->pending_perm16 = p16;
                    c->pending_perm = NULL;
                } else {
                    c->pending_perm = perm;
                }
            } else {
                c->pending_perm = perm;
            }
            c->pending_st = st;
            c->pending_st_prefix = pfx;
            c->pending_st_nblocks = nb;
            __atomic_store_n(&c->sort_state, 2, __ATOMIC_RELEASE);
        } else {
            free(perm);
            free(st);
            __atomic_store_n(&c->sort_state, 0, __ATOMIC_RELEASE);
        }
        adb_seg_unpin_mask(seg, sort_mask);
    }
    return NULL;
}

static void crack_enqueue_sort(adb_crack_index* c, const adb_segment* seg) {
    if (!c || !seg || c->nrows < 2) return;
    int expected = 0;
    if (!__atomic_compare_exchange_n(&c->sort_state, &expected, 1, 0,
                                     __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
        return;
    }
    {
        uint32_t sort_mask = (1u << COL_AMOUNT) | (c->st_by_perm ? (1u << COL_STATUS) : 0u);
        if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, sort_mask) != 0) {
            __atomic_store_n(&c->sort_state, 0, __ATOMIC_RELEASE);
            return;
        }
    }
    c->sort_seg = seg;
    pthread_mutex_lock(&g_sort_mu);
    if (!g_sort_worker_started) {
        g_sort_stop = 0;
        if (pthread_create(&g_sort_worker, NULL, crack_sort_worker_main, NULL) == 0) {
            g_sort_worker_started = 1;
        }
    }
    if (!g_sort_worker_started) {
        pthread_mutex_unlock(&g_sort_mu);
        __atomic_store_n(&c->sort_state, 0, __ATOMIC_RELEASE);
        return;
    }
    c->sort_next = NULL;
    if (g_sort_tail) g_sort_tail->sort_next = c;
    else g_sort_head = c;
    g_sort_tail = c;
    pthread_cond_signal(&g_sort_cv);
    pthread_mutex_unlock(&g_sort_mu);
}

static void crack_try_publish_sort(adb_crack_index* c) {
    if (!c || __atomic_load_n(&c->sort_state, __ATOMIC_ACQUIRE) != 2) return;
    if (c->pending_perm16) {
        uint16_t* old16 = c->perm16;
        c->perm16 = c->pending_perm16;
        c->pending_perm16 = NULL;
        free(old16);
    } else if (c->pending_perm) {
        uint32_t* old = c->perm;
        c->perm = c->pending_perm;
        c->pending_perm = NULL;
        c->use_u16 = 0;
        free(c->perm16); c->perm16 = NULL;
        free(old);
    }
    if (c->pending_st) {
        uint8_t* olds = c->st_by_perm;
        c->st_by_perm = c->pending_st;
        c->pending_st = NULL;
        free(olds);
    }
    if (c->pending_st_prefix) {
        uint16_t* oldp = c->st_prefix;
        c->st_prefix = c->pending_st_prefix;
        c->st_nblocks = c->pending_st_nblocks;
        c->pending_st_prefix = NULL;
        c->pending_st_nblocks = 0;
        free(oldp);
    }
    if (c->pending_cdf_ready) {
        c->cdf_min = c->pending_cdf_min;
        c->cdf_max = c->pending_cdf_max;
        memcpy(c->cdf_pos, c->pending_cdf_pos, sizeof(c->cdf_pos));
        c->cdf_max_err = c->pending_cdf_max_err;
        c->cdf_ready = 1;
        c->pending_cdf_ready = 0;
    }
    c->sorted = 1;
    c->nbounds = 0;
    c->bytes_used = crack_calc_bytes(c);
    __atomic_store_n(&c->sort_state, 3, __ATOMIC_RELEASE);
}

void* adb_c_crack_new(void* sp, int64_t col_in) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || col_in < 0 || col_in > 5) return NULL;
    const uint32_t adb_pin_m_ = ((col_in) >= 0 && (col_in) < 6 ? (1u << (unsigned)(col_in)) : 0u) | (col_in == COL_AMOUNT ? (1u << COL_STATUS) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return NULL;
    uint32_t n = seg->nrows;
    adb_crack_index* c = (adb_crack_index*)calloc(1, sizeof(adb_crack_index));
    if (!c) { if (adb_pin_m_on) adb_seg_unpin_mask(seg, adb_pin_m_); return NULL; }
    c->magic = ADB_CRACK_MAGIC;
    c->col = (int)col_in;
    c->nrows = n;
    c->use_u16 = (n <= 65536u);
    if (c->use_u16) {
        c->perm16 = (uint16_t*)malloc((n > 0 ? n : 1) * sizeof(uint16_t));
        if (!c->perm16) { free(c); if (adb_pin_m_on) adb_seg_unpin_mask(seg, adb_pin_m_); return NULL;}
        for (uint32_t i = 0; i < n; i++) c->perm16[i] = (uint16_t)i;
    } else {
        c->perm = (uint32_t*)malloc((n > 0 ? n : 1) * sizeof(uint32_t));
        if (!c->perm) { free(c); if (adb_pin_m_on) adb_seg_unpin_mask(seg, adb_pin_m_); return NULL;}
        for (uint32_t i = 0; i < n; i++) c->perm[i] = i;
    }
    c->bcap = 16;
    c->bounds = (adb_crack_bound*)malloc(c->bcap * sizeof(adb_crack_bound));
    if (!c->bounds) { free(c->perm); free(c->perm16); free(c); if (adb_pin_m_on) adb_seg_unpin_mask(seg, adb_pin_m_); return NULL;}
    c->nbounds = 0;
    c->bytes_used = sizeof(adb_crack_index) + (size_t)n * sizeof(uint32_t) +
                    (size_t)c->bcap * sizeof(adb_crack_bound);
    if (c->col == COL_AMOUNT) {
        c->st_by_perm = (uint8_t*)malloc(n > 0 ? n : 1);
        if (c->st_by_perm) {
            for (uint32_t i = 0; i < n; i++) {
                int32_t st = seg_st_at(seg, i);
                c->st_by_perm[i] = (st >= 0 && st < 255) ? (uint8_t)st : 255;
            }
            c->bytes_used += (size_t)n;
        }
    }
    c->sorted = 0;
    c->cdf_ready = 0;
    c->cdf_min = 0;
    c->cdf_max = 0;
    c->cdf_max_err = 0;
    c->st_prefix = NULL;
    c->st_nblocks = 0;
    c->pending_perm = NULL;
    c->pending_st = NULL;
    c->pending_st_prefix = NULL;
    c->pending_st_nblocks = 0;
    c->pending_cdf_ready = 0;
    c->sort_state = 0;
    c->sort_seg = NULL;
    c->sort_next = NULL;
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return c;
}

int64_t adb_c_crack_bytes(void* p) {
    adb_crack_index* c = (adb_crack_index*)p;
    return (c && c->magic == ADB_CRACK_MAGIC) ? (int64_t)c->bytes_used : 0;
}

int64_t adb_c_crack_bounds_count(void* p) {
    adb_crack_index* c = (adb_crack_index*)p;
    return (c && c->magic == ADB_CRACK_MAGIC) ? (int64_t)c->nbounds : 0;
}

static uint32_t crack_ensure_bound(adb_crack_index* c, const adb_segment* seg,
                                   int64_t pivot, uint32_t* out_scanned) {
    crack_try_publish_sort(c);
    adb_segment* pseg = (adb_segment*)(uintptr_t)seg;
    const uint32_t pm = (c->col >= 0 && c->col < 6) ? (1u << (unsigned)c->col) : 0u;
    const int pon = pseg && pseg->on_disk;
    adb_seg_pin_ensure_mask(pseg, pm);
    /* Binary search existing bounds */
    uint32_t l = 0, r = c->nbounds;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (c->bounds[m].val < pivot) l = m + 1;
        else r = m;
    }
    if (l < c->nbounds && c->bounds[l].val == pivot) {
        *out_scanned = 0;
        { uint32_t crack_ret_ = c->bounds[l].pos; if (pon) adb_seg_unpin_mask(pseg, pm); return crack_ret_; }
    }
    uint32_t lo_p = (l == 0) ? 0 : c->bounds[l - 1].pos;
    uint32_t hi_p = (l < c->nbounds) ? c->bounds[l].pos : c->nrows;
    if (c->sorted && c->col == COL_AMOUNT) {

        uint32_t a = lo_p, b = hi_p;
        if (c->cdf_ready) {
            if (pivot <= c->cdf_min) {
                a = 0; b = 0;
            } else if (pivot > c->cdf_max) {
                a = c->nrows; b = c->nrows;
            } else {
                uint32_t pred = crack_cdf_predict(pivot, c->cdf_min, c->cdf_max, c->cdf_pos, c->nrows);
                uint32_t err = c->cdf_max_err;
                uint32_t ml = (pred > err) ? (pred - err) : 0;
                uint32_t mr = (pred + err + 1 < c->nrows) ? (pred + err + 1) : c->nrows;
                if (ml > a) a = ml;
                if (mr < b) b = mr;
            }
        }
        if (c->use_u16 && seg->amt_enc == ADB_ENC_U16) {
            const uint16_t* p16 = c->perm16;
            const uint16_t* amts = seg->amounts_u16;
            int64_t base = seg->amt_base;
            if (pivot <= base) { b = a; }
            else if (pivot > base + 65535) { a = b; }
            else {
                uint16_t thr = (uint16_t)(pivot - base);
                while (a < b) { uint32_t m = a + ((b - a) >> 1); if (amts[p16[m]] < thr) a = m + 1; else b = m; }
            }
        } else if (c->use_u16 && seg->amt_enc == ADB_ENC_DELTA32) {
            const uint16_t* p16 = c->perm16;
            const uint32_t* amts = seg->amounts_u32;
            int64_t base = seg->amt_base;
            if (pivot <= base) { b = a; }
            else if (pivot > base + (int64_t)UINT32_MAX) { a = b; }
            else {
                uint32_t thr = (uint32_t)(pivot - base);
                while (a < b) { uint32_t m = a + ((b - a) >> 1); if (amts[p16[m]] < thr) a = m + 1; else b = m; }
            }
        } else if (!c->use_u16 && seg->amt_enc == ADB_ENC_U16) {
            const uint32_t* perm = c->perm;
            const uint16_t* amts = seg->amounts_u16;
            int64_t base = seg->amt_base;
            if (pivot <= base) { b = a; }
            else if (pivot > base + 65535) { a = b; }
            else {
                uint16_t thr = (uint16_t)(pivot - base);
                while (a < b) { uint32_t m = a + ((b - a) >> 1); if (amts[perm[m]] < thr) a = m + 1; else b = m; }
            }
        } else if (!c->use_u16 && seg->amt_enc == ADB_ENC_DELTA32) {
            const uint32_t* perm = c->perm;
            const uint32_t* amts = seg->amounts_u32;
            int64_t base = seg->amt_base;
            if (pivot <= base) { b = a; }
            else if (pivot > base + (int64_t)UINT32_MAX) { a = b; }
            else {
                uint32_t thr = (uint32_t)(pivot - base);
                while (a < b) { uint32_t m = a + ((b - a) >> 1); if (amts[perm[m]] < thr) a = m + 1; else b = m; }
            }
        } else {
            while (a < b) {
                uint32_t m = a + ((b - a) >> 1);
                if (seg_amt_at(seg, crack_perm_at(c, m)) < pivot) a = m + 1;
                else b = m;
            }
        }
        *out_scanned = 0;
        if (c->nbounds >= c->bcap) {
            uint32_t ncap = c->bcap * 2;
            adb_crack_bound* nb = (adb_crack_bound*)realloc(c->bounds, ncap * sizeof(adb_crack_bound));
            if (nb) {
                c->bounds = nb;
                c->bcap = ncap;
                c->bytes_used = crack_calc_bytes(c);
            }
        }
        if (c->nbounds < c->bcap) {
            if (l < c->nbounds) {
                memmove(c->bounds + l + 1, c->bounds + l, (c->nbounds - l) * sizeof(adb_crack_bound));
            }
            c->bounds[l].val = pivot;
            c->bounds[l].pos = a;
            c->nbounds++;
        }
        { uint32_t crack_ret_ = a; if (pon) adb_seg_unpin_mask(pseg, pm); return crack_ret_; }
    }
    *out_scanned = hi_p - lo_p;

    /* In-place partition perm[lo_p .. hi_p) around pivot: < pivot on left, >= pivot on right */
    int col = c->col;
    uint32_t i = lo_p, j = hi_p;
    if (c->use_u16) {
        uint16_t* p16 = c->perm16;
        if (col == COL_AMOUNT) {
            if (seg->amt_enc == ADB_ENC_U16 && pivot > seg->amt_base && pivot <= seg->amt_base + 65535) {
                const uint16_t* amts = seg->amounts_u16;
                uint16_t thr = (uint16_t)(pivot - seg->amt_base);
                while (i < j) {
                    while (i < j && amts[p16[i]] < thr) i++;
                    while (i < j && amts[p16[j - 1]] >= thr) j--;
                    if (i < j) {
                        uint16_t t = p16[i]; p16[i] = p16[j - 1]; p16[j - 1] = t;
                        if (c->st_by_perm) { uint8_t u = c->st_by_perm[i]; c->st_by_perm[i] = c->st_by_perm[j - 1]; c->st_by_perm[j - 1] = u; }
                        i++; j--;
                    }
                }
            } else if (seg->amt_enc == ADB_ENC_DELTA32 && pivot > seg->amt_base && pivot <= seg->amt_base + (int64_t)UINT32_MAX) {
                const uint32_t* amts = seg->amounts_u32;
                uint32_t thr = (uint32_t)(pivot - seg->amt_base);
                while (i < j) {
                    while (i < j && amts[p16[i]] < thr) i++;
                    while (i < j && amts[p16[j - 1]] >= thr) j--;
                    if (i < j) {
                        uint16_t t = p16[i]; p16[i] = p16[j - 1]; p16[j - 1] = t;
                        if (c->st_by_perm) { uint8_t u = c->st_by_perm[i]; c->st_by_perm[i] = c->st_by_perm[j - 1]; c->st_by_perm[j - 1] = u; }
                        i++; j--;
                    }
                }
            } else {
                while (i < j) {
                    while (i < j && seg_amt_at(seg, p16[i]) < pivot) i++;
                    while (i < j && seg_amt_at(seg, p16[j - 1]) >= pivot) j--;
                    if (i < j) {
                        uint16_t t = p16[i]; p16[i] = p16[j - 1]; p16[j - 1] = t;
                        if (c->st_by_perm) { uint8_t u = c->st_by_perm[i]; c->st_by_perm[i] = c->st_by_perm[j - 1]; c->st_by_perm[j - 1] = u; }
                        i++; j--;
                    }
                }
            }
        } else if (col == COL_TS) {
            while (i < j) {
                while (i < j && seg_ts_at(seg, p16[i]) < pivot) i++;
                while (i < j && seg_ts_at(seg, p16[j - 1]) >= pivot) j--;
                if (i < j) { uint16_t t = p16[i]; p16[i] = p16[j - 1]; p16[j - 1] = t; i++; j--; }
            }
        } else {
            while (i < j) {
                while (i < j && col_val_i64(seg, col, p16[i]) < pivot) i++;
                while (i < j && col_val_i64(seg, col, p16[j - 1]) >= pivot) j--;
                if (i < j) { uint16_t t = p16[i]; p16[i] = p16[j - 1]; p16[j - 1] = t; i++; j--; }
            }
        }
    } else {
        uint32_t* perm = c->perm;
        if (col == COL_AMOUNT) {
            while (i < j) {
                while (i < j && seg_amt_at(seg, perm[i]) < pivot) i++;
                while (i < j && seg_amt_at(seg, perm[j - 1]) >= pivot) j--;
                if (i < j) {
                    uint32_t t = perm[i]; perm[i] = perm[j - 1]; perm[j - 1] = t;
                    if (c->st_by_perm) { uint8_t u = c->st_by_perm[i]; c->st_by_perm[i] = c->st_by_perm[j - 1]; c->st_by_perm[j - 1] = u; }
                    i++; j--;
                }
            }
        } else if (col == COL_TS) {
            while (i < j) {
                while (i < j && seg_ts_at(seg, perm[i]) < pivot) i++;
                while (i < j && seg_ts_at(seg, perm[j - 1]) >= pivot) j--;
                if (i < j) { uint32_t t = perm[i]; perm[i] = perm[j - 1]; perm[j - 1] = t; i++; j--; }
            }
        } else {
            while (i < j) {
                while (i < j && col_val_i64(seg, col, perm[i]) < pivot) i++;
                while (i < j && col_val_i64(seg, col, perm[j - 1]) >= pivot) j--;
                if (i < j) { uint32_t t = perm[i]; perm[i] = perm[j - 1]; perm[j - 1] = t; i++; j--; }
            }
        }
    }
    uint32_t pos = i;

    /* Insert (pivot, pos) at index l */
    if (c->nbounds >= c->bcap) {
        uint32_t ncap = c->bcap * 2;
        adb_crack_bound* nb = (adb_crack_bound*)realloc(c->bounds, ncap * sizeof(adb_crack_bound));
        if (nb) {
            c->bounds = nb;
            c->bcap = ncap;
            c->bytes_used = crack_calc_bytes(c);
        }
    }
    if (c->nbounds < c->bcap) {
        if (l < c->nbounds) {
            memmove(c->bounds + l + 1, c->bounds + l, (c->nbounds - l) * sizeof(adb_crack_bound));
        }
        c->bounds[l].val = pivot;
        c->bounds[l].pos = pos;
        c->nbounds++;
    }
    { uint32_t crack_ret_ = pos; if (pon) adb_seg_unpin_mask(pseg, pm); return crack_ret_; }
}

static int64_t crack_emit_slice(const adb_crack_index* c, uint32_t p1, uint32_t p2, uint32_t extra_scanned) {
    uint32_t cnt = (p2 > p1) ? (p2 - p1) : 0;
    scan_res_reset(extra_scanned + cnt);
    if (cnt == 0) return 0;
    if (cnt > g_scan_res.cap) {
        uint32_t ncap = g_scan_res.cap ? g_scan_res.cap : 1024;
        while (ncap < cnt) ncap *= 2;
        uint32_t* nd = (uint32_t*)realloc(g_scan_res.idxs, ncap * sizeof(uint32_t));
        if (!nd) return -1;
        g_scan_res.idxs = nd;
        g_scan_res.cap = ncap;
    }
    if (c->use_u16) {
        for (uint32_t k = 0; k < cnt; k++) g_scan_res.idxs[k] = (uint32_t)c->perm16[p1 + k];
    } else {
        memcpy(g_scan_res.idxs, c->perm + p1, cnt * sizeof(uint32_t));
    }
    g_scan_res.count = cnt;
    if (cnt > 1) qsort(g_scan_res.idxs, cnt, sizeof(uint32_t), cmp_u32);
    return (int64_t)cnt;
}

int64_t adb_c_crack_range(void* cp, void* sp, int64_t lo, int64_t hi) {
    adb_crack_index* c = (adb_crack_index*)cp;
    adb_segment* seg = (adb_segment*)sp;
    if (!c || c->magic != ADB_CRACK_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    uint32_t sc1 = 0, sc2 = 0;
    uint32_t p1 = crack_ensure_bound(c, seg, lo, &sc1);
    uint32_t p2 = crack_ensure_bound(c, seg, hi + 1, &sc2);
    return crack_emit_slice(c, p1, p2, sc1 + sc2);
}

int64_t adb_c_crack_ge(void* cp, void* sp, int64_t lo) {
    adb_crack_index* c = (adb_crack_index*)cp;
    adb_segment* seg = (adb_segment*)sp;
    if (!c || c->magic != ADB_CRACK_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    uint32_t sc1 = 0;
    uint32_t p1 = crack_ensure_bound(c, seg, lo, &sc1);
    return crack_emit_slice(c, p1, c->nrows, sc1);
}

int64_t adb_c_crack_le(void* cp, void* sp, int64_t hi) {
    adb_crack_index* c = (adb_crack_index*)cp;
    adb_segment* seg = (adb_segment*)sp;
    if (!c || c->magic != ADB_CRACK_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    uint32_t sc2 = 0;
    uint32_t p2 = crack_ensure_bound(c, seg, hi + 1, &sc2);
    return crack_emit_slice(c, 0, p2, sc2);
}

/* --- Native Ordered Projection Index (4 B/row compact uint32_t perm) --- */

typedef struct ord_sort_ctx {
    const adb_segment* seg;
    int col;
} ord_sort_ctx;

static ord_sort_ctx g_ord_ctx = { NULL, 0 };

static int cmp_ord_idx(const void* a, const void* b) {
    uint32_t ia = *(const uint32_t*)a;
    uint32_t ib = *(const uint32_t*)b;
    int64_t va = col_val_i64(g_ord_ctx.seg, g_ord_ctx.col, ia);
    int64_t vb = col_val_i64(g_ord_ctx.seg, g_ord_ctx.col, ib);
    if (va != vb) return (va > vb) - (va < vb);
    return (ia > ib) - (ia < ib);
}

void adb_c_ord_free(void* p) {
    adb_ord_index* o = (adb_ord_index*)p;
    if (!o) return;
    if (o->magic == ADB_ORD_MAGIC) {
        free(o->perm);
        o->magic = 0;
    }
    free(o);
}

void* adb_c_ord_build(void* sp, int64_t col_in) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || col_in < 0 || col_in > 5) return NULL;
    const uint32_t adb_pin_m_ = ((col_in) >= 0 && (col_in) < 6 ? (1u << (unsigned)(col_in)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) return NULL;
    uint32_t n = seg->nrows;
    adb_ord_index* o = (adb_ord_index*)calloc(1, sizeof(adb_ord_index));
    if (!o) return NULL;
    o->magic = ADB_ORD_MAGIC;
    o->col = (int)col_in;
    o->nrows = n;
    o->perm = (uint32_t*)malloc((n > 0 ? n : 1) * sizeof(uint32_t));
    if (!o->perm) { free(o); return NULL;}
    for (uint32_t i = 0; i < n; i++) o->perm[i] = i;
    if (n > 1) {
        g_ord_ctx.seg = seg;
        g_ord_ctx.col = (int)col_in;
        qsort(o->perm, n, sizeof(uint32_t), cmp_ord_idx);
    }
    o->bytes_used = sizeof(adb_ord_index) + (size_t)n * sizeof(uint32_t);
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return o;
}

int64_t adb_c_ord_bytes(void* p) {
    adb_ord_index* o = (adb_ord_index*)p;
    return (o && o->magic == ADB_ORD_MAGIC) ? (int64_t)o->bytes_used : 0;
}

int64_t adb_c_ord_range(void* op, void* sp, int64_t lo, int64_t hi) {
    adb_ord_index* o = (adb_ord_index*)op;
    adb_segment* seg = (adb_segment*)sp;
    if (!o || o->magic != ADB_ORD_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    uint32_t n = o->nrows;
    const uint32_t* perm = o->perm;
    int col = o->col;
    const uint32_t pm = (col >= 0 && col < 6) ? (1u << (unsigned)col) : 0u;
    const int pon = seg->on_disk;
    if (adb_seg_pin_ensure_mask(seg, pm) != 0) { scan_res_reset(0); return 0; }
    uint32_t l = 0, r = n;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (col_val_i64(seg, col, perm[m]) < lo) l = m + 1;
        else r = m;
    }
    uint32_t i0 = l;
    l = i0; r = n;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (col_val_i64(seg, col, perm[m]) <= hi) l = m + 1;
        else r = m;
    }
    uint32_t i1 = l;
    uint32_t cnt = i1 - i0;
    scan_res_reset(cnt);
    if (cnt == 0) { int64_t ord_ret_ = 0; if (pon) adb_seg_unpin_mask(seg, pm); return ord_ret_; }
    if (cnt > g_scan_res.cap) {
        uint32_t ncap = g_scan_res.cap ? g_scan_res.cap : 1024;
        while (ncap < cnt) ncap *= 2;
        uint32_t* nd = (uint32_t*)realloc(g_scan_res.idxs, ncap * sizeof(uint32_t));
        if (!nd) { int64_t ord_ret_ = -1; if (pon) adb_seg_unpin_mask(seg, pm); return ord_ret_; }
        g_scan_res.idxs = nd;
        g_scan_res.cap = ncap;
    }
    memcpy(g_scan_res.idxs, perm + i0, cnt * sizeof(uint32_t));
    g_scan_res.count = cnt;
    if (cnt > 1) qsort(g_scan_res.idxs, cnt, sizeof(uint32_t), cmp_u32);
    { int64_t ord_ret_ = (int64_t)cnt; if (pon) adb_seg_unpin_mask(seg, pm); return ord_ret_; }
}


/* --- v2-3 Native residual-filtered index lookups (zero wasted row materialization) --- */

int64_t adb_c_hidx_filter_eq_eq(void* hp, void* sp, int64_t v1, const char* s1,
                                int64_t c2, int64_t v2, const char* s2) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    const uint32_t adb_pin_m_ = ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    int64_t k1 = v1;
    if (h->col == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0;}
        k1 = tc;
    }
    if (c2 == COL_TAG) {
        int32_t tc = s2 ? adb_lookup_tag(seg, s2, strlen(s2)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0;}
        v2 = tc;
    }
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, k1, &off, &cnt)) {
        scan_res_reset(0); return 0;
    }

    scan_res_reset(cnt);
    if (c2 == COL_STATUS) {
        int32_t sv = (int32_t)v2;

        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (seg_st_at(seg, ri) == sv) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else if (c2 == COL_TENANT) {
        int32_t tv = (int32_t)v2;

        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (seg_ten_at(seg, ri) == tv) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else if (c2 == COL_TAG) {
        int32_t tcv = (int32_t)v2;

        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (seg_tag_at(seg, ri) == tcv) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (col_val_i64(seg, (int)c2, ri) == v2) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_hidx_filter_eq_ge(void* hp, void* sp, int64_t v1, const char* s1,
                                int64_t c2, int64_t lo2) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    const uint32_t adb_pin_m_ = ((c2) >= 0 && (c2) < 6 ? (1u << (unsigned)(c2)) : 0u);
    const int adb_pin_m_on = seg && ((adb_segment*)(uintptr_t)seg)->on_disk;
    if (adb_seg_pin_ensure_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_) != 0) { return 0; }
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    int64_t k1 = v1;
    if (h->col == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(0); return 0;}
        k1 = tc;
    }
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, k1, &off, &cnt)) {
        scan_res_reset(0); return 0;
    }

    uint32_t i0 = 0;
    if (c2 == COL_TS && seg->ts_ordered) {

        uint32_t l = 0, r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) < lo2) l = m + 1;
            else r = m;
        }
        i0 = l;
        scan_res_reset(cnt - i0);
        for (uint32_t k = i0; k < cnt; k++) {
            if (scan_res_push(hidx_post_at(h, off, k)) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }
        }
        if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
        return (int64_t)g_scan_res.count;
    }
    scan_res_reset(cnt);
    if (c2 == COL_AMOUNT) {

        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (seg_amt_at(seg, ri) >= lo2) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    } else {
        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (col_val_i64(seg, (int)c2, ri) >= lo2) { if (scan_res_push(ri) != 0) { if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_); return -1; }}
        }
    }
    if (adb_pin_m_on) adb_seg_unpin_mask((adb_segment*)(uintptr_t)seg, adb_pin_m_);
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_hidx_filter_and4(void* hp, void* sp,
                               int64_t c1, int64_t v1,
                               int64_t c2, int64_t v2,
                               int64_t c3, const char* s3,
                               int64_t c4, int64_t lo4) {
    adb_hash_index* h = (adb_hash_index*)hp;
    adb_segment* seg = (adb_segment*)sp;
    if (!h || h->magic != ADB_HIDX_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) {
        scan_res_reset(0); return 0;
    }
    uint32_t pin_mask = 0;
    if (c1 >= 0 && c1 < 6) pin_mask |= (1u << (unsigned)c1);
    if (c2 >= 0 && c2 < 6) pin_mask |= (1u << (unsigned)c2);
    if (c3 >= 0 && c3 < 6) pin_mask |= (1u << (unsigned)c3);
    if (c4 >= 0 && c4 < 6) pin_mask |= (1u << (unsigned)c4);
    if (adb_seg_pin_ensure_mask(seg, pin_mask) != 0) {
        scan_res_reset(0); return 0;
    }
    int64_t v3 = 0;
    if (c3 == COL_TAG) {
        int32_t tc = s3 ? adb_lookup_tag(seg, s3, strlen(s3)) : -1;
        if (tc < 0) { adb_seg_unpin_mask(seg, pin_mask); scan_res_reset(0); return 0; }
        v3 = tc;
    } else if (s3) {
        v3 = strtoll(s3, NULL, 10);
    }
    int64_t key = (h->col == c1) ? v1 : (h->col == c2) ? v2 : (h->col == c3) ? v3 : v1;
    uint32_t off = 0, cnt = 0;
    if (!hidx_find_slot(h, key, &off, &cnt)) {
        adb_seg_unpin_mask(seg, pin_mask); scan_res_reset(0); return 0;
    }

    uint32_t i0 = 0;
    if (c4 == COL_TS && seg->ts_ordered) {

        uint32_t l = 0, r = cnt;
        while (l < r) {
            uint32_t m = l + ((r - l) >> 1);
            if (seg_ts_at(seg, hidx_post_at(h, off, m)) < lo4) l = m + 1;
            else r = m;
        }
        i0 = l;
    }
    scan_res_reset(cnt - i0);
    if (c1 == COL_TENANT && c2 == COL_STATUS && c3 == COL_TAG && c4 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1, sv = (int32_t)v2, tcv = (int32_t)v3;



        for (uint32_t k = i0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (seg_ten_at(seg, ri) == tv && seg_st_at(seg, ri) == sv && seg_tag_at(seg, ri) == tcv) {
                if (scan_res_push(ri) != 0) { adb_seg_unpin_mask(seg, pin_mask); return -1; }
            }
        }
    } else {
        for (uint32_t k = i0; k < cnt; k++) {
            uint32_t ri = hidx_post_at(h, off, k);
            if (col_val_i64(seg, (int)c1, ri) == v1 &&
                col_val_i64(seg, (int)c2, ri) == v2 &&
                col_val_i64(seg, (int)c3, ri) == v3 &&
                col_val_i64(seg, (int)c4, ri) >= lo4) {
                if (scan_res_push(ri) != 0) { adb_seg_unpin_mask(seg, pin_mask); return -1; }
            }
        }
    }
    adb_seg_unpin_mask(seg, pin_mask);
    return (int64_t)g_scan_res.count;
}


/* --- v2-3 Native Top-K slice + single-call TSV formatter for zero-FFI-churn reads --- */

static char*  g_fmt_buf = NULL;
static size_t g_fmt_cap = 0;

static int fmt_reserve(size_t need) {
    if (need <= g_fmt_cap) return 0;
    size_t ncap = g_fmt_cap ? g_fmt_cap * 2 : 16384;
    while (ncap < need) ncap *= 2;
    char* nb = (char*)realloc(g_fmt_buf, ncap);
    if (!nb) return -1;
    g_fmt_buf = nb;
    g_fmt_cap = ncap;
    return 0;
}

/* Slice g_scan_res in place to at most limit rows (from_tail=1 keeps last limit in reverse order). */
int64_t adb_c_res_slice(int64_t limit, int64_t from_tail) {
    if (limit <= 0) {
        g_scan_res.count = 0;
        return 0;
    }
    uint32_t lim = (uint32_t)limit;
    uint32_t cnt = g_scan_res.count;
    if (from_tail) {
        uint32_t take = cnt < lim ? cnt : lim;
        uint32_t start = cnt - take;
        if (start > 0) {
            memmove(g_scan_res.idxs, g_scan_res.idxs + start, take * sizeof(uint32_t));
        }
        /* Reverse so newest (highest ts/id) comes first */
        for (uint32_t i = 0, j = take ? take - 1 : 0; i < j; i++, j--) {
            uint32_t t = g_scan_res.idxs[i];
            g_scan_res.idxs[i] = g_scan_res.idxs[j];
            g_scan_res.idxs[j] = t;
        }
        g_scan_res.count = take;
    } else {
        if (cnt > lim) g_scan_res.count = lim;
    }
    return (int64_t)g_scan_res.count;
}

/* Format current g_scan_res rows for segment sp into a single TSV string:
 *   mode 0: id\tts\ttenant\tstatus\tamount\ttag\n
 *   mode 1: id\tts\tamount\n
 *   mode 2: id\n
 */
const char* adb_c_res_format_tsv(void* sp, int64_t mode) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || g_scan_res.count == 0) return "";
    size_t est = (size_t)g_scan_res.count * 96 + 64;
    if (fmt_reserve(est) != 0) return "";
    const uint32_t pm = (mode == 0) ? 0x3Fu : (mode == 1 ? ((1u << COL_ID) | (1u << COL_TS) | (1u << COL_AMOUNT)) : (1u << COL_ID));
    const int pon = seg->on_disk;
    if (adb_seg_pin_ensure_mask(seg, pm) != 0) return "";
    size_t pos = 0;
    for (uint32_t k = 0; k < g_scan_res.count; k++) {
        uint32_t ri = g_scan_res.idxs[k];
        if (fmt_reserve(pos + 160) != 0) { if (pon) adb_seg_unpin_mask(seg, pm); return ""; }
        int n = 0;
        if (mode == 0) {
            int32_t tc = seg_tag_at(seg, ri);
            n = snprintf(g_fmt_buf + pos, g_fmt_cap - pos, "%lld\t%lld\t%d\t%d\t%lld\t%s\n",
                         (long long)seg_id_at(seg, ri), (long long)seg_ts_at(seg, ri),
                         seg_ten_at(seg, ri), seg_st_at(seg, ri),
                         (long long)seg_amt_at(seg, ri), seg->tag_dict[tc]);
        } else if (mode == 1) {
            n = snprintf(g_fmt_buf + pos, g_fmt_cap - pos, "%lld\t%lld\t%lld\n",
                         (long long)seg_id_at(seg, ri), (long long)seg_ts_at(seg, ri),
                         (long long)seg_amt_at(seg, ri));
        } else {
            n = snprintf(g_fmt_buf + pos, g_fmt_cap - pos, "%lld\n",
                         (long long)seg_id_at(seg, ri));
        }
        if (n > 0) pos += (size_t)n;
    }
    g_fmt_buf[pos] = '\0';
    if (pon) adb_seg_unpin_mask(seg, pm);
    return g_fmt_buf;
}


/* --- v2-3/v2-4 Native Mutable Delta (reuses adb_segment C11 scan/count/agg/TSV primitives) --- */

static int seg_grow(adb_segment* seg, uint32_t need) {
    if (need <= seg->cap) return 0;
    uint32_t ncap = seg->cap ? seg->cap * 2 : 1024;
    while (ncap < need) ncap *= 2;
    int64_t* n_ids = (int64_t*)realloc(seg->ids, ncap * sizeof(int64_t));
    int64_t* n_tss = (int64_t*)realloc(seg->tss, ncap * sizeof(int64_t));
    int32_t* n_tens = (int32_t*)realloc(seg->tenants, ncap * sizeof(int32_t));
    int32_t* n_stats = (int32_t*)realloc(seg->statuses, ncap * sizeof(int32_t));
    int64_t* n_amts = (int64_t*)realloc(seg->amounts, ncap * sizeof(int64_t));
    int32_t* n_tcs = (int32_t*)realloc(seg->tag_codes, ncap * sizeof(int32_t));
    if (n_ids) seg->ids = n_ids;
    if (n_tss) seg->tss = n_tss;
    if (n_tens) seg->tenants = n_tens;
    if (n_stats) seg->statuses = n_stats;
    if (n_amts) seg->amounts = n_amts;
    if (n_tcs) seg->tag_codes = n_tcs;
    if (!n_ids || !n_tss || !n_tens || !n_stats || !n_amts || !n_tcs) return -1;
    seg->cap = ncap;
    return 0;
}

void* adb_c_delta_new(int64_t cap_in) {
    uint32_t cap = (cap_in <= 0) ? 1024 : (uint32_t)cap_in;
    adb_segment* seg = alloc_seg_with_cap(cap);
    if (!seg) return NULL;
    seg->id_ordered = 1;
    seg->ts_ordered = 1;
    seg->checksum = 0;
    return seg;
}

int64_t adb_c_delta_push(void* sp, int64_t id, int64_t ts, int64_t tenant,
                         int64_t status, int64_t amount, const char* tag) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || !tag) return -1;
    if (seg->nrows >= seg->cap) {
        if (seg_grow(seg, seg->nrows + 1) != 0) return -1;
    }
    size_t tlen = strlen(tag);
    int32_t tc = adb_intern_tag(&seg->tag_dict, &seg->tag_lens, &seg->tag_dict_len, &seg->tag_dict_cap, tag, tlen);
    if (tc < 0) return -1;
    uint32_t i = seg->nrows++;
    seg->ids[i] = id;
    seg->tss[i] = ts;
    seg->tenants[i] = (int32_t)tenant;
    seg->statuses[i] = (int32_t)status;
    seg->amounts[i] = amount;
    seg->tag_codes[i] = tc;
    seg->checksum += id;
    if (i > 0) {
        if (id <= seg->ids[i - 1]) seg->id_ordered = 0;
        if (ts < seg->tss[i - 1]) seg->ts_ordered = 0;
    }
    if (seg->pk_cap > 0) {
        free(seg->pk_keys); free(seg->pk_vals);
        seg->pk_keys = NULL; seg->pk_vals = NULL; seg->pk_cap = 0;
    }
    return (int64_t)seg->nrows;
}

int64_t adb_c_delta_push_csv(void* sp, const char* buf) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || !buf) return -1;
    const char* p = buf;
    int64_t added = 0;
    while (*p) {
        while (*p == '\n' || *p == '\r') p++;
        if (!*p) break;
        const char* line_end = p;
        while (*line_end && *line_end != '\n' && *line_end != '\r') line_end++;
        const char* cur = p;
        int64_t id, ts, tenant, status, amount;
        if (parse_i64(&cur, line_end, &id) == 0 && cur < line_end && *cur == ',') {
            cur++;
            if (parse_i64(&cur, line_end, &ts) == 0 && cur < line_end && *cur == ',') {
                cur++;
                if (parse_i64(&cur, line_end, &tenant) == 0 && cur < line_end && *cur == ',') {
                    cur++;
                    if (parse_i64(&cur, line_end, &status) == 0 && cur < line_end && *cur == ',') {
                        cur++;
                        if (parse_i64(&cur, line_end, &amount) == 0 && cur < line_end && *cur == ',') {
                            cur++;
                            size_t tlen = (size_t)(line_end - cur);
                            if (seg->nrows >= seg->cap && seg_grow(seg, seg->nrows + 1) != 0) return -1;
                            int32_t tc = adb_intern_tag(&seg->tag_dict, &seg->tag_lens, &seg->tag_dict_len, &seg->tag_dict_cap, cur, tlen);
                            if (tc < 0) return -1;
                            uint32_t i = seg->nrows++;
                            seg->ids[i] = id;
                            seg->tss[i] = ts;
                            seg->tenants[i] = (int32_t)tenant;
                            seg->statuses[i] = (int32_t)status;
                            seg->amounts[i] = amount;
                            seg->tag_codes[i] = tc;
                            seg->checksum += id;
                            if (i > 0) {
                                if (id <= seg->ids[i - 1]) seg->id_ordered = 0;
                                if (ts < seg->tss[i - 1]) seg->ts_ordered = 0;
                            }
                            added++;
                        }
                    }
                }
            }
        }
        p = line_end;
    }
    if (added > 0 && seg->pk_cap > 0) {
        free(seg->pk_keys); free(seg->pk_vals);
        seg->pk_keys = NULL; seg->pk_vals = NULL; seg->pk_cap = 0;
    }
    return added;
}

void adb_c_delta_clear(void* sp) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return;
    seg->nrows = 0;
    seg->checksum = 0;
    seg->id_ordered = 1;
    seg->ts_ordered = 1;
    if (seg->pk_cap > 0) {
        free(seg->pk_keys); free(seg->pk_vals);
        seg->pk_keys = NULL; seg->pk_vals = NULL; seg->pk_cap = 0;
    }
}

void* adb_c_delta_freeze(void* sp, int64_t next_cap_in) {
    adb_segment* d = (adb_segment*)sp;
    if (!d || d->magic != ADB_SEG_MAGIC || d->nrows == 0) return NULL;
    adb_seg_compute_meta(d);
    uint32_t next_cap = (next_cap_in <= 0) ? 1024 : (uint32_t)next_cap_in;
    adb_segment* fresh = alloc_seg_with_cap(next_cap);
    if (!fresh) return NULL;
    adb_segment* frozen = (adb_segment*)calloc(1, sizeof(adb_segment));
    if (!frozen) { adb_seg_finalizer(fresh); return NULL; }
    *frozen = *d;
    /* Transfer fresh empty buffers into delta d */
    *d = *fresh;
    d->id_ordered = 1;
    d->ts_ordered = 1;
    d->checksum = 0;
    free(fresh);
    return frozen;
}


/* --- v2-3 Native Catalog Fast-Path Router (uses Aura-managed native segments & indexes) --- */

#define ADB_CAT_MAGIC 0x41444243u /* 'ADBC' */

typedef struct adb_cat_entry {
    int64_t          seg_id;
    adb_segment*     seg;
    adb_hash_index*  hidx[6];
    adb_crack_index* crack[6];
} adb_cat_entry;

typedef struct adb_catalog {
    uint32_t       magic;
    adb_cat_entry* entries;
    uint32_t       len;
    uint32_t       cap;
    adb_segment*   delta;
    void*          wal;
    adb_col_cache* cache;
    int64_t        last_stats[6]; /* 0:row_cnt, 1:zm_ex, 2:idx_hits, 3:unidx, 4:rows_sc, 5:hot_sid */
    int64_t        cum_stats[6];  /* cumulative since last sync to Aura */
    int64_t        win_size;
    int64_t        win_queries;
    int64_t        adaptive_on;
    /* Last unindexed hot query sample for Aura observer sync (template 1..6) */
    int64_t        win_unidx_cnt[7];
    int64_t        win_tot_cnt[7];
    int64_t        win_hot_sid;
    int64_t        last_sample_args[5]; /* concrete args of most recent unindexed query */
    char           last_sample_tag[32];
    /* v2-4 dual-threshold window */
    int64_t        win_start_ms;       /* monotonic ms of first query in current window; 0 = empty */
    int64_t        win_scan_us;        /* cumulative engine query time in current window */
    int64_t        time_threshold_ms;  /* T */
    int64_t        snap_tot[7];        /* per-template counts of the window handed to Aura */
    int64_t        snap_unidx[7];
    int64_t        snap_scan_us;
    int64_t        snap_wall_ms;
    int64_t        last_query_us;
    int64_t        max_query_us;       /* max engine query time since last read */
    int64_t        last_trigger;       /* 1 = count, 2 = time */
    int64_t        sample_args[7][5];  /* most recent args per template */
    char           sample_tags[7][32];
} adb_catalog;

static char*  g_cat_buf = NULL;
static size_t g_cat_cap = 0;
static size_t g_cat_pos = 0;

static int cat_buf_reserve(size_t need) {
    if (need <= g_cat_cap) return 0;
    size_t ncap = g_cat_cap ? g_cat_cap * 2 : 32768;
    while (ncap < need) ncap *= 2;
    char* nb = (char*)realloc(g_cat_buf, ncap);
    if (!nb) return -1;
    g_cat_buf = nb;
    g_cat_cap = ncap;
    return 0;
}

static void cat_buf_reset(void) {
    g_cat_pos = 0;
    if (cat_buf_reserve(64) == 0) g_cat_buf[0] = '\0';
}

static char* cat_put_u64(char* p, uint64_t v) {
    char tmp[24];
    int n = 0;
    do {
        tmp[n++] = (char)('0' + (v % 10));
        v /= 10;
    } while (v);
    while (n) *p++ = tmp[--n];
    return p;
}

static char* cat_put_i64(char* p, int64_t v) {
    if (v < 0) {
        *p++ = '-';
        return cat_put_u64(p, (uint64_t)(-(v + 1)) + 1);
    }
    return cat_put_u64(p, (uint64_t)v);
}

static void cat_buf_append_res(adb_segment* seg, int64_t mode) {
    uint32_t m = (mode == 2) ? (1u << COL_ID) : (mode == 1 ? ((1u << COL_ID) | (1u << COL_TS) | (1u << COL_AMOUNT)) : 0x3Fu);
    if (g_scan_res.count > 0) adb_seg_pin_ensure_mask(seg, m);
    for (uint32_t k = 0; k < g_scan_res.count; k++) {
        uint32_t ri = g_scan_res.idxs[k];
        if (cat_buf_reserve(g_cat_pos + 160) != 0) return;
        char* p = g_cat_buf + g_cat_pos;
        if (mode == 0) {
            int32_t tc = seg_tag_at(seg, ri);
            const char* tag = seg->tag_dict[tc] ? seg->tag_dict[tc] : "";
            p = cat_put_i64(p, seg_id_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_ts_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_ten_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_st_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_amt_at(seg, ri)); *p++ = '\t';
            size_t tl = strlen(tag);
            memcpy(p, tag, tl);
            p += tl;
            *p++ = '\n';
        } else if (mode == 1) {
            p = cat_put_i64(p, seg_id_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_ts_at(seg, ri)); *p++ = '\t';
            p = cat_put_i64(p, seg_amt_at(seg, ri)); *p++ = '\n';
        } else {
            p = cat_put_i64(p, seg_id_at(seg, ri)); *p++ = '\n';
        }
        g_cat_pos = (size_t)(p - g_cat_buf);
    }
    if (g_scan_res.count > 0) adb_seg_unpin_mask(seg, m);
    if (g_cat_buf) g_cat_buf[g_cat_pos] = '\0';
}

void* adb_c_cat_new(void) {
    adb_catalog* c = (adb_catalog*)calloc(1, sizeof(adb_catalog));
    if (!c) return NULL;
    c->magic = ADB_CAT_MAGIC;
    return c;
}

void adb_c_cat_free(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c) return;
    if (c->magic == ADB_CAT_MAGIC) {
        if (c->cache) {
            for (uint32_t i = 0; i < c->len; i++) {
                if (c->entries[i].seg) adb_cache_detach_seg(c->entries[i].seg);
            }
            pthread_mutex_destroy(&c->cache->mu);
            free(c->cache);
            c->cache = NULL;
        }
        free(c->entries);
        c->entries = NULL;
        c->len = 0; c->cap = 0;
        c->magic = 0;
    }
    free(c);
}

void adb_c_cat_set_delta(void* cp, void* dp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return;
    c->delta = (adb_segment*)dp;
}

void adb_c_cat_add_seg(void* cp, int64_t seg_id, void* sp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || !sp) return;
    if (c->len >= c->cap) {
        uint32_t ncap = c->cap ? c->cap * 2 : 16;
        adb_cat_entry* ne = (adb_cat_entry*)realloc(c->entries, ncap * sizeof(adb_cat_entry));
        if (!ne) return;
        c->entries = ne;
        c->cap = ncap;
    }
    adb_cat_entry* e = &c->entries[c->len++];
    memset(e, 0, sizeof(*e));
    e->seg_id = seg_id;
    e->seg = (adb_segment*)sp;
}

static adb_cat_entry* cat_find_entry(adb_catalog* c, int64_t seg_id) {
    for (uint32_t i = 0; i < c->len; i++) {
        if (c->entries[i].seg_id == seg_id) return &c->entries[i];
    }
    return NULL;
}

void adb_c_cat_set_hidx(void* cp, int64_t seg_id, int64_t col, void* hp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || col < 0 || col > 5) return;
    adb_cat_entry* e = cat_find_entry(c, seg_id);
    if (e) e->hidx[col] = (adb_hash_index*)hp;
}

void adb_c_cat_drop_hidx(void* cp, int64_t seg_id, int64_t col) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || col < 0 || col > 5) return;
    adb_cat_entry* e = cat_find_entry(c, seg_id);
    if (e) e->hidx[col] = NULL;
}

void adb_c_cat_set_crack(void* cp, int64_t seg_id, int64_t col, void* kp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || col < 0 || col > 5) return;
    adb_cat_entry* e = cat_find_entry(c, seg_id);
    if (e) e->crack[col] = (adb_crack_index*)kp;
}

void adb_c_cat_drop_crack(void* cp, int64_t seg_id, int64_t col) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || col < 0 || col > 5) return;
    adb_cat_entry* e = cat_find_entry(c, seg_id);
    if (e) e->crack[col] = NULL;
}

int64_t adb_c_cat_stat_at(void* cp, int64_t idx) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || idx < 0 || idx > 5) return 0;
    return c->last_stats[idx];
}

const char* adb_c_cat_query_pk(void* cp, int64_t id) {
    adb_catalog* c = (adb_catalog*)cp;
    cat_buf_reset();
    if (!c || c->magic != ADB_CAT_MAGIC) return "";
    memset(c->last_stats, 0, sizeof(c->last_stats));
    if (c->len > 0) c->last_stats[5] = c->entries[c->len - 1].seg_id;
    if (c->delta && c->delta->nrows > 0 &&
        id >= c->delta->zm_min[COL_ID] && id <= c->delta->zm_max[COL_ID]) {
        int64_t ri = adb_c_seg_find_pk(c->delta, id);
        c->last_stats[4] += 1;
        if (ri >= 0) {
            scan_res_reset(1);
            scan_res_push((uint32_t)ri);
            cat_buf_append_res(c->delta, 0);
            c->last_stats[0] = 1;
            return g_cat_buf ? g_cat_buf : "";
        }
    }
    for (int64_t i = (int64_t)c->len - 1; i >= 0; i--) {
        adb_segment* seg = c->entries[i].seg;
        if (seg->nrows == 0) continue;
        if (id < seg->zm_min[COL_ID] || id > seg->zm_max[COL_ID]) {
            c->last_stats[1] += 1;
            continue;
        }
        int64_t ri = adb_c_seg_find_pk(seg, id);
        c->last_stats[4] += 1;
        if (ri >= 0) {
            scan_res_reset(1);
            scan_res_push((uint32_t)ri);
            cat_buf_append_res(seg, 0);
            c->last_stats[0] = 1;
            return g_cat_buf ? g_cat_buf : "";
        }
    }
    return g_cat_buf ? g_cat_buf : "";
}

const char* adb_c_cat_query_tenant_ts(void* cp, int64_t tenant, int64_t lo, int64_t hi, int64_t k) {
    adb_catalog* c = (adb_catalog*)cp;
    cat_buf_reset();
    if (!c || c->magic != ADB_CAT_MAGIC) return "";
    memset(c->last_stats, 0, sizeof(c->last_stats));
    if (c->len > 0) c->last_stats[5] = c->entries[c->len - 1].seg_id;
    int64_t got = 0;
    if (c->delta && c->delta->nrows > 0 && got < k &&
        tenant >= c->delta->zm_min[COL_TENANT] && tenant <= c->delta->zm_max[COL_TENANT] &&
        hi >= c->delta->zm_min[COL_TS] && lo <= c->delta->zm_max[COL_TS]) {
        int64_t n = adb_c_seg_scan_and2_eq_range(c->delta, COL_TENANT, tenant, "", COL_TS, lo, hi);
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 1);
            cat_buf_append_res(c->delta, 0);
            got += take;
        }
    }
    for (int64_t i = (int64_t)c->len - 1; i >= 0 && got < k; i--) {
        adb_cat_entry* e = &c->entries[i];
        adb_segment* seg = e->seg;
        if (seg->nrows == 0) continue;
        if (tenant < seg->zm_min[COL_TENANT] || tenant > seg->zm_max[COL_TENANT] ||
            hi < seg->zm_min[COL_TS] || lo > seg->zm_max[COL_TS]) {
            c->last_stats[1] += 1;
            continue;
        }
        int64_t n = 0;
        if (e->hidx[COL_TENANT]) {
            n = adb_c_hidx_lookup_eq_range(e->hidx[COL_TENANT], seg, tenant, "", COL_TS, lo, hi);
            c->last_stats[2] += 1;
        } else {
            n = adb_c_seg_scan_and2_eq_range(seg, COL_TENANT, tenant, "", COL_TS, lo, hi);
            c->last_stats[3] += 1;
        }
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 1);
            cat_buf_append_res(seg, 0);
            got += take;
        }
    }
    c->last_stats[0] = got;
    return g_cat_buf ? g_cat_buf : "";
}

const char* adb_c_cat_query_incident(void* cp, int64_t tenant, int64_t status, const char* tag, int64_t ts_lo, int64_t k) {
    adb_catalog* c = (adb_catalog*)cp;
    cat_buf_reset();
    if (!c || c->magic != ADB_CAT_MAGIC) return "";
    memset(c->last_stats, 0, sizeof(c->last_stats));
    if (c->len > 0) c->last_stats[5] = c->entries[c->len - 1].seg_id;
    int64_t got = 0;
    if (c->delta && c->delta->nrows > 0 && got < k &&
        tenant >= c->delta->zm_min[COL_TENANT] && tenant <= c->delta->zm_max[COL_TENANT] &&
        status >= c->delta->zm_min[COL_STATUS] && status <= c->delta->zm_max[COL_STATUS] &&
        ts_lo <= c->delta->zm_max[COL_TS]) {
        int64_t n = adb_c_seg_scan_and4(c->delta, COL_TENANT, tenant, COL_STATUS, status, COL_TAG, tag, COL_TS, ts_lo);
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 1);
            cat_buf_append_res(c->delta, 1);
            got += take;
        }
    }
    for (int64_t i = (int64_t)c->len - 1; i >= 0 && got < k; i--) {
        adb_cat_entry* e = &c->entries[i];
        adb_segment* seg = e->seg;
        if (seg->nrows == 0) continue;
        if (tenant < seg->zm_min[COL_TENANT] || tenant > seg->zm_max[COL_TENANT] ||
            status < seg->zm_min[COL_STATUS] || status > seg->zm_max[COL_STATUS] ||
            ts_lo > seg->zm_max[COL_TS]) {
            c->last_stats[1] += 1;
            continue;
        }
        adb_hash_index* h = e->hidx[COL_TENANT] ? e->hidx[COL_TENANT]
                          : e->hidx[COL_TAG]    ? e->hidx[COL_TAG]
                          : e->hidx[COL_STATUS];
        int64_t n = 0;
        if (h) {
            n = adb_c_hidx_filter_and4(h, seg, COL_TENANT, tenant, COL_STATUS, status, COL_TAG, tag, COL_TS, ts_lo);
            c->last_stats[2] += 1;
        } else {
            n = adb_c_seg_scan_and4(seg, COL_TENANT, tenant, COL_STATUS, status, COL_TAG, tag, COL_TS, ts_lo);
            c->last_stats[3] += 1;
        }
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 1);
            cat_buf_append_res(seg, 1);
            got += take;
        }
    }
    c->last_stats[0] = got;
    return g_cat_buf ? g_cat_buf : "";
}

int64_t adb_c_cat_agg_status(void* cp, int64_t ts_lo, int64_t ts_hi, int64_t amt_lo, int64_t s1, int64_t s2) {
    adb_catalog* c = (adb_catalog*)cp;
    memset(g_agg_out, 0, sizeof(g_agg_out));
    if (!c || c->magic != ADB_CAT_MAGIC) return 0;
    memset(c->last_stats, 0, sizeof(c->last_stats));
    int64_t tc1 = 0, tsum1 = 0, tc2 = 0, tsum2 = 0, tsc = 0;
    for (uint32_t i = 0; i < c->len; i++) {
        adb_segment* seg = c->entries[i].seg;
        if (seg->nrows == 0) continue;
        if (ts_lo > seg->zm_max[COL_TS] || ts_hi < seg->zm_min[COL_TS] || amt_lo > seg->zm_max[COL_AMOUNT]) {
            c->last_stats[1] += 1;
            continue;
        }
        c->last_stats[5] = c->entries[i].seg_id;
        if (c->entries[i].crack[COL_AMOUNT]) {
            const uint32_t q3_mask = (1u << COL_TS) | (1u << COL_AMOUNT) | (1u << COL_STATUS);
            adb_seg_pin_ensure_mask(seg, q3_mask);
            adb_crack_index* ck = c->entries[i].crack[COL_AMOUNT];
            uint32_t sc1 = 0;
            uint32_t p1 = crack_ensure_bound(ck, seg, amt_lo, &sc1);
            int u8_st = (seg->st_enc == ADB_ENC_U8 && s1 >= 0 && s1 <= 255 && s2 >= 0 && s2 <= 255);
            if (u8_st && seg->ts_enc == ADB_ENC_STRIDE1) {
                const uint8_t* sts = seg->statuses_u8;
                int64_t abase = seg->amt_base;
                int64_t tbase = seg->ts_base;
                uint32_t rlo = (ts_lo <= tbase) ? 0u : ((uint64_t)(ts_lo - tbase) > seg->nrows ? seg->nrows : (uint32_t)(ts_lo - tbase));
                uint32_t rhi = (ts_hi < tbase) ? 0u : ((uint64_t)(ts_hi - tbase) + 1 >= seg->nrows ? seg->nrows : (uint32_t)(ts_hi - tbase) + 1);
                uint8_t u1 = (uint8_t)s1, u2 = (uint8_t)s2;
                if (ck->use_u16 && seg->amt_enc == ADB_ENC_U16) {
                    const uint16_t* p16 = ck->perm16;
                    const uint16_t* amts = seg->amounts_u16;
                    for (uint32_t j = p1; j < ck->nrows; j++) {
                        uint32_t r = p16[j];
                        if (r >= rlo && r < rhi) {
                            uint8_t st = sts[r];
                            if (st == u1) { tc1++; tsum1 += abase + (int64_t)amts[r]; }
                            else if (st == u2) { tc2++; tsum2 += abase + (int64_t)amts[r]; }
                        }
                    }
                } else if (ck->use_u16 && seg->amt_enc == ADB_ENC_DELTA32) {
                    const uint16_t* p16 = ck->perm16;
                    const uint32_t* amts = seg->amounts_u32;
                    for (uint32_t j = p1; j < ck->nrows; j++) {
                        uint32_t r = p16[j];
                        if (r >= rlo && r < rhi) {
                            uint8_t st = sts[r];
                            if (st == u1) { tc1++; tsum1 += abase + (int64_t)amts[r]; }
                            else if (st == u2) { tc2++; tsum2 += abase + (int64_t)amts[r]; }
                        }
                    }
                } else if (!ck->use_u16 && seg->amt_enc == ADB_ENC_U16) {
                    const uint32_t* perm = ck->perm;
                    const uint16_t* amts = seg->amounts_u16;
                    for (uint32_t j = p1; j < ck->nrows; j++) {
                        uint32_t r = perm[j];
                        if (r >= rlo && r < rhi) {
                            uint8_t st = sts[r];
                            if (st == u1) { tc1++; tsum1 += abase + (int64_t)amts[r]; }
                            else if (st == u2) { tc2++; tsum2 += abase + (int64_t)amts[r]; }
                        }
                    }
                } else if (!ck->use_u16 && seg->amt_enc == ADB_ENC_DELTA32) {
                    const uint32_t* perm = ck->perm;
                    const uint32_t* amts = seg->amounts_u32;
                    for (uint32_t j = p1; j < ck->nrows; j++) {
                        uint32_t r = perm[j];
                        if (r >= rlo && r < rhi) {
                            uint8_t st = sts[r];
                            if (st == u1) { tc1++; tsum1 += abase + (int64_t)amts[r]; }
                            else if (st == u2) { tc2++; tsum2 += abase + (int64_t)amts[r]; }
                        }
                    }
                } else {
                    for (uint32_t j = p1; j < ck->nrows; j++) {
                        uint32_t r = crack_perm_at(ck, j);
                        if (r >= rlo && r < rhi) {
                            uint8_t st = sts[r];
                            if (st == u1) { tc1++; tsum1 += seg_amt_at(seg, r); }
                            else if (st == u2) { tc2++; tsum2 += seg_amt_at(seg, r); }
                        }
                    }
                }
            } else {
                for (uint32_t j = p1; j < ck->nrows; j++) {
                    uint32_t r = crack_perm_at(ck, j);
                    int64_t t = seg_ts_at(seg, r);
                    if (t >= ts_lo && t <= ts_hi) {
                        int64_t st = (int64_t)seg_st_at(seg, r);
                        if (st == s1) { tc1++; tsum1 += seg_amt_at(seg, r); }
                        else if (st == s2) { tc2++; tsum2 += seg_amt_at(seg, r); }
                    }
                }
            }
            adb_seg_unpin_mask(seg, q3_mask);
            tsc += (int64_t)(sc1 + (ck->nrows - p1));
            c->last_stats[2] += 1;
        } else {
            adb_c_seg_agg_status(seg, ts_lo, ts_hi, amt_lo, s1, s2);
            tc1 += g_agg_out[0]; tsum1 += g_agg_out[1];
            tc2 += g_agg_out[2]; tsum2 += g_agg_out[3];
            tsc += g_agg_out[4];
            c->last_stats[3] += 1;
        }
    }
    if (c->delta && c->delta->nrows > 0 &&
        ts_lo <= c->delta->zm_max[COL_TS] && ts_hi >= c->delta->zm_min[COL_TS] &&
        amt_lo <= c->delta->zm_max[COL_AMOUNT]) {
        adb_c_seg_agg_status(c->delta, ts_lo, ts_hi, amt_lo, s1, s2);
        tc1 += g_agg_out[0]; tsum1 += g_agg_out[1];
        tc2 += g_agg_out[2]; tsum2 += g_agg_out[3];
        tsc += g_agg_out[4];
    }
    g_agg_out[0] = tc1; g_agg_out[1] = tsum1;
    g_agg_out[2] = tc2; g_agg_out[3] = tsum2;
    g_agg_out[4] = tsc;
    c->last_stats[4] = tsc;
    return tsc;
}

const char* adb_c_cat_query_tag_status(void* cp, const char* tag, int64_t status, int64_t k) {
    adb_catalog* c = (adb_catalog*)cp;
    cat_buf_reset();
    if (!c || c->magic != ADB_CAT_MAGIC) return "";
    memset(c->last_stats, 0, sizeof(c->last_stats));
    if (c->len > 0) c->last_stats[5] = c->entries[c->len - 1].seg_id;
    int64_t got = 0;
    for (uint32_t i = 0; i < c->len && got < k; i++) {
        adb_cat_entry* e = &c->entries[i];
        adb_segment* seg = e->seg;
        if (seg->nrows == 0) continue;
        if (status < seg->zm_min[COL_STATUS] || status > seg->zm_max[COL_STATUS]) {
            c->last_stats[1] += 1;
            continue;
        }
        int64_t n = 0;
        if (e->hidx[COL_TAG] && e->hidx[COL_STATUS]) {
            n = adb_c_hidx_intersect2(e->hidx[COL_TAG], e->hidx[COL_STATUS], seg, 0, tag, status, "");
            c->last_stats[2] += 1;
        } else if (e->hidx[COL_TAG]) {
            n = adb_c_hidx_filter_eq_eq(e->hidx[COL_TAG], seg, 0, tag, COL_STATUS, status, "");
            c->last_stats[2] += 1;
        } else if (e->hidx[COL_STATUS]) {
            n = adb_c_hidx_filter_eq_eq(e->hidx[COL_STATUS], seg, status, "", COL_TAG, 0, tag);
            c->last_stats[2] += 1;
        } else {
            n = adb_c_seg_scan_and2_eq_eq(seg, COL_TAG, 0, tag, COL_STATUS, status, "");
            c->last_stats[3] += 1;
        }
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 0);
            cat_buf_append_res(seg, 2);
            got += take;
        }
    }
    if (c->delta && c->delta->nrows > 0 && got < k) {
        int64_t n = adb_c_seg_scan_and2_eq_eq(c->delta, COL_TAG, 0, tag, COL_STATUS, status, "");
        c->last_stats[4] += g_last_scanned;
        if (n > 0) {
            int64_t take = adb_c_res_slice(k - got, 0);
            cat_buf_append_res(c->delta, 2);
            got += take;
        }
    }
    c->last_stats[0] = got;
    return g_cat_buf ? g_cat_buf : "";
}

int64_t adb_c_cat_count_status_amt(void* cp, int64_t status, int64_t lo, int64_t hi) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return 0;
    memset(c->last_stats, 0, sizeof(c->last_stats));
    int64_t total = 0;
    for (uint32_t i = 0; i < c->len; i++) {
        adb_cat_entry* e = &c->entries[i];
        adb_segment* seg = e->seg;
        if (seg->nrows == 0) continue;
        if (status < seg->zm_min[COL_STATUS] || status > seg->zm_max[COL_STATUS] ||
            hi < seg->zm_min[COL_AMOUNT] || lo > seg->zm_max[COL_AMOUNT]) {
            c->last_stats[1] += 1;
            continue;
        }
        c->last_stats[5] = e->seg_id;
        if (e->crack[COL_AMOUNT]) {
            const uint32_t csm = (1u << COL_STATUS) | (1u << COL_AMOUNT);
            const int cson = seg->on_disk;
            adb_seg_pin_ensure_mask(seg, csm);
            adb_crack_index* ck = e->crack[COL_AMOUNT];
            uint32_t sc1 = 0, sc2 = 0;
            uint32_t p1 = crack_ensure_bound(ck, seg, lo, &sc1);
            uint32_t p2 = crack_ensure_bound(ck, seg, hi + 1, &sc2);
            int64_t cnt = 0;
            if (ck->sorted && ck->st_prefix && ck->st_by_perm &&
                status >= 0 && status < ADB_ST_CLASSES && p2 > p1) {
                const uint8_t* sp = ck->st_by_perm;
                const uint8_t want = (uint8_t)status;
                uint32_t b1 = (p1 + ADB_ST_BLOCK - 1) / ADB_ST_BLOCK;
                uint32_t b2 = p2 / ADB_ST_BLOCK;
                if (b2 > b1) {
                    uint32_t head_end = b1 * ADB_ST_BLOCK;
                    uint32_t tail_start = b2 * ADB_ST_BLOCK;
                    for (uint32_t j = p1; j < head_end; j++) cnt += (sp[j] == want);
                    cnt += (int64_t)ck->st_prefix[(size_t)b2 * ADB_ST_CLASSES + (size_t)status] -
                           (int64_t)ck->st_prefix[(size_t)b1 * ADB_ST_CLASSES + (size_t)status];
                    for (uint32_t j = tail_start; j < p2; j++) cnt += (sp[j] == want);
                } else {
                    for (uint32_t j = p1; j < p2; j++) cnt += (sp[j] == want);
                }
            } else if (ck->st_by_perm && status >= 0 && status < 255) {
                const uint8_t* sp = ck->st_by_perm;
                const uint8_t want = (uint8_t)status;
                for (uint32_t j = p1; j < p2; j++) {
                    cnt += (sp[j] == want);
                }
            } else {
                for (uint32_t j = p1; j < p2; j++) {
                    if ((int64_t)seg_st_at(seg, crack_perm_at(ck, j)) == status) cnt++;
                }
            }
            total += cnt;
            g_last_scanned = (int64_t)(sc1 + sc2 + (p2 > p1 ? p2 - p1 : 0));
            c->last_stats[2] += 1;
            if (cson) adb_seg_unpin_mask(seg, csm);
        } else if (e->hidx[COL_STATUS]) {
            total += adb_c_hidx_count_eq_range(e->hidx[COL_STATUS], seg, status, "", COL_AMOUNT, lo, hi);
            c->last_stats[2] += 1;
        } else {
            total += adb_c_seg_count_and2_eq_range(seg, COL_STATUS, status, "", COL_AMOUNT, lo, hi);
            c->last_stats[3] += 1;
        }
        c->last_stats[4] += g_last_scanned;
    }
    if (c->delta && c->delta->nrows > 0 &&
        status >= c->delta->zm_min[COL_STATUS] && status <= c->delta->zm_max[COL_STATUS] &&
        hi >= c->delta->zm_min[COL_AMOUNT] && lo <= c->delta->zm_max[COL_AMOUNT]) {
        total += adb_c_seg_count_and2_eq_range(c->delta, COL_STATUS, status, "", COL_AMOUNT, lo, hi);
        c->last_stats[4] += g_last_scanned;
    }
    c->last_stats[0] = total;
    return total;
}


/* --- v2-3 Single-FFI-call Line-Protocol Data-Plane Executor (Control Plane stays 100% in Aura) --- */

void adb_c_cat_config(void* cp, int64_t adaptive_on, int64_t win_size) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return;
    c->adaptive_on = adaptive_on ? 1 : 0;
    c->win_size = (win_size > 0) ? win_size : 20;
    c->win_queries = 0;
    c->win_scan_us = 0;
    c->win_start_ms = 0;
    if (c->time_threshold_ms <= 0) c->time_threshold_ms = 1000;
}


static int64_t adb_mono_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}
static int64_t g_q_t0_us = 0;

int64_t adb_c_cat_should_decide(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || !c->adaptive_on) return 0;
    if (c->win_queries <= 0) return 0;
    {
        int64_t thr = c->time_threshold_ms > 0 ? c->time_threshold_ms : 1000;
        int64_t now_ms = adb_mono_us() / 1000;
        int count_ready = c->win_queries >= c->win_size;
        int time_ready = (c->win_scan_us >= thr * 1000) ||
                         (c->win_start_ms > 0 && now_ms - c->win_start_ms >= thr);
        if (!count_ready && !time_ready) return 0;
        c->last_trigger = count_ready ? 1 : 2;
    }
    int64_t max_unidx = 0;
    for (int t = 1; t <= 6; t++) {
        if (c->win_unidx_cnt[t] > max_unidx) max_unidx = c->win_unidx_cnt[t];
    }
    /* Even when every query is flagged indexed, a window whose queries burned more
     * than the time threshold is not actually served well (e.g. Q4_STATUS_AMT using a
     * status index on segments that lack an amount crack). Let Aura decide then. */
    if (max_unidx < 3 && c->win_scan_us < (c->time_threshold_ms > 0 ? c->time_threshold_ms : 1000) * 1000) {
        /* Converged steady state: reset window in C without stalling hot path */
        c->win_queries = 0;
        c->win_scan_us = 0;
        c->win_start_ms = 0;
        for (int t = 1; t <= 6; t++) { c->win_unidx_cnt[t] = 0; c->win_tot_cnt[t] = 0; }
        return 0;
    }
    return 1;
}

int64_t adb_c_cat_take_cum_stat(void* cp, int64_t idx) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || idx < 0 || idx > 5) return 0;
    int64_t v = c->cum_stats[idx];
    c->cum_stats[idx] = 0;
    return v;
}

/* Returns winning template id (1..6) with highest unindexed scan count in current window, or 0 */
int64_t adb_c_cat_take_win_top(void* cp, int64_t* out_cnt) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return 0;
    int64_t best_t = 0, best_c = 0;
    for (int t = 1; t <= 6; t++) {
        c->snap_tot[t] = c->win_tot_cnt[t];
        c->snap_unidx[t] = c->win_unidx_cnt[t];
        if (c->win_unidx_cnt[t] > best_c) { best_c = c->win_unidx_cnt[t]; best_t = t; }
        c->win_unidx_cnt[t] = 0;
        c->win_tot_cnt[t] = 0;
    }
    c->snap_scan_us = c->win_scan_us;
    c->snap_wall_ms = c->win_start_ms > 0 ? adb_mono_us() / 1000 - c->win_start_ms : 0;
    c->win_scan_us = 0;
    c->win_start_ms = 0;
    c->win_queries = 0;
    if (out_cnt) *out_cnt = best_c;
    return best_t;
}

static int64_t g_last_win_cnt = 0;
int64_t adb_c_cat_take_win_top_tpl(void* cp) {
    g_last_win_cnt = 0;
    return adb_c_cat_take_win_top(cp, &g_last_win_cnt);
}
int64_t adb_c_cat_last_win_cnt(void) { return g_last_win_cnt; }
int64_t adb_c_cat_win_hot_sid(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    return (c && c->magic == ADB_CAT_MAGIC) ? c->win_hot_sid : 0;
}
int64_t adb_c_cat_sample_arg(void* cp, int64_t i) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || i < 0 || i > 4) return 0;
    return c->last_sample_args[i];
}
const char* adb_c_cat_sample_tag(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    return (c && c->magic == ADB_CAT_MAGIC) ? c->last_sample_tag : "web";
}

static void cat_record_q(adb_catalog* c, int tpl, int64_t a0, int64_t a1, int64_t a2, int64_t a3, const char* tag) {
    c->cum_stats[0] += 1;                  /* queries */
    c->cum_stats[1] += c->last_stats[1];   /* zm_ex */
    c->cum_stats[2] += c->last_stats[2];   /* idx_hits */
    c->cum_stats[3] += c->last_stats[3];   /* unidx */
    c->cum_stats[4] += c->last_stats[4];   /* rows_sc */
    if (c->last_stats[5] > 0) c->win_hot_sid = c->last_stats[5];
    if (c->adaptive_on) {
        int64_t now_us = adb_mono_us();
        int64_t dt = g_q_t0_us > 0 ? now_us - g_q_t0_us : 0;
        if (dt < 0) dt = 0;
        c->last_query_us = dt;
        if (dt > c->max_query_us) c->max_query_us = dt;
        if (c->win_queries == 0) c->win_start_ms = now_us / 1000;
        c->win_scan_us += dt;
        c->win_queries++;
        c->win_tot_cnt[tpl]++;
        c->sample_args[tpl][0] = a0; c->sample_args[tpl][1] = a1;
        c->sample_args[tpl][2] = a2; c->sample_args[tpl][3] = a3;
        if (tag) {
            strncpy(c->sample_tags[tpl], tag, sizeof(c->sample_tags[tpl]) - 1);
            c->sample_tags[tpl][sizeof(c->sample_tags[tpl]) - 1] = '\0';
        }
        int used_idx = (c->last_stats[2] > 0 || c->last_stats[3] == 0);
        if (!used_idx) {
            c->win_unidx_cnt[tpl]++;
            c->last_sample_args[0] = a0; c->last_sample_args[1] = a1;
            c->last_sample_args[2] = a2; c->last_sample_args[3] = a3;
            if (tag) {
                strncpy(c->last_sample_tag, tag, sizeof(c->last_sample_tag) - 1);
                c->last_sample_tag[sizeof(c->last_sample_tag) - 1] = '\0';
            }
        }
    }
}

static char*  g_resp_buf = NULL;
static size_t g_resp_cap = 0;

static const char* make_rows_resp(int64_t nrows, const char* body) {
    size_t blen = body ? strlen(body) : 0;
    size_t need = blen + 64;
    if (need > g_resp_cap) {
        size_t ncap = g_resp_cap ? g_resp_cap * 2 : 32768;
        while (ncap < need) ncap *= 2;
        char* nb = (char*)realloc(g_resp_buf, ncap);
        if (!nb) return "ROWS\t0\n";
        g_resp_buf = nb;
        g_resp_cap = ncap;
    }
    int h = snprintf(g_resp_buf, g_resp_cap, "ROWS\t%lld\n", (long long)nrows);
    if (blen > 0) memcpy(g_resp_buf + h, body, blen);
    g_resp_buf[h + blen] = '\0';
    return g_resp_buf;
}

/* Executes hot-path query lines in a single FFI call; returns "" if line should be handled by Aura. */
const char* adb_c_cat_insert_line(void* cp, const char* line);
const char* adb_c_cat_exec_line(void* cp, const char* line) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || !line) return "";
    g_q_t0_us = adb_mono_us();
    if (strncmp(line, "INS\t", 4) == 0) {
        const char* r = adb_c_cat_insert_line(cp, line);
        /* If the delta reached a segment, hand control back to Aura to freeze. */
        if (c->delta && c->delta->nrows >= 65536) {
            static char fr[96];
            snprintf(fr, sizeof(fr), "FREEZE%s", r + 2);
            return fr;
        }
        return r;
    }
    if (strncmp(line, "Q1_PK\t", 6) == 0) {
        int64_t id = strtoll(line + 6, NULL, 10);
        const char* body = adb_c_cat_query_pk(c, id);
        cat_record_q(c, 1, id, 0, 0, 0, NULL);
        return make_rows_resp(c->last_stats[0], body);
    }
    if (strncmp(line, "Q1_TENANT_TS\t", 13) == 0) {
        char* e = NULL;
        int64_t ten = strtoll(line + 13, &e, 10);
        int64_t lo = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        int64_t hi = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        const char* body = adb_c_cat_query_tenant_ts(c, ten, lo, hi, 50);
        cat_record_q(c, 2, ten, lo, hi, 0, NULL);
        return make_rows_resp(c->last_stats[0], body);
    }
    if (strncmp(line, "Q2_INCIDENT\t", 12) == 0) {
        char* e = NULL;
        int64_t ten = strtoll(line + 12, &e, 10);
        int64_t st = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        const char* t0 = (*e == '\t') ? (e + 1) : "";
        const char* t1 = strchr(t0, '\t');
        char tag[64];
        size_t tlen = t1 ? (size_t)(t1 - t0) : strlen(t0);
        if (tlen >= sizeof(tag)) tlen = sizeof(tag) - 1;
        memcpy(tag, t0, tlen); tag[tlen] = '\0';
        int64_t ts_lo = t1 ? strtoll(t1 + 1, NULL, 10) : 0;
        const char* body = adb_c_cat_query_incident(c, ten, st, tag, ts_lo, 100);
        cat_record_q(c, 3, ten, st, ts_lo, 0, tag);
        return make_rows_resp(c->last_stats[0], body);
    }
    if (strncmp(line, "Q3_RISK_AGG\t", 12) == 0) {
        char* e = NULL;
        int64_t lo = strtoll(line + 12, &e, 10);
        int64_t hi = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        int64_t amt = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        int64_t s1 = (*e == '\t') ? strtoll(e + 1, &e, 10) : 2;
        int64_t s2 = (*e == '\t') ? strtoll(e + 1, &e, 10) : 3;
        adb_c_cat_agg_status(c, lo, hi, amt, s1, s2);
        cat_record_q(c, 4, lo, hi, amt, 0, NULL);
        char b[256];
        int nr = 0, pos = 0;
        int64_t c1 = g_agg_out[0], sum1 = g_agg_out[1], c2 = g_agg_out[2], sum2 = g_agg_out[3];
        if (s1 <= s2) {
            if (c1 > 0) { pos += snprintf(b + pos, sizeof(b) - (size_t)pos, "%lld\t%lld\t%lld\n", (long long)s1, (long long)c1, (long long)sum1); nr++; }
            if (c2 > 0 && s2 != s1) { pos += snprintf(b + pos, sizeof(b) - (size_t)pos, "%lld\t%lld\t%lld\n", (long long)s2, (long long)c2, (long long)sum2); nr++; }
        } else {
            if (c2 > 0) { pos += snprintf(b + pos, sizeof(b) - (size_t)pos, "%lld\t%lld\t%lld\n", (long long)s2, (long long)c2, (long long)sum2); nr++; }
            if (c1 > 0) { pos += snprintf(b + pos, sizeof(b) - (size_t)pos, "%lld\t%lld\t%lld\n", (long long)s1, (long long)c1, (long long)sum1); nr++; }
        }
        b[pos] = '\0';
        return make_rows_resp(nr, b);
    }
    if (strncmp(line, "Q4_TAG_STATUS\t", 14) == 0) {
        const char* t0 = line + 14;
        const char* t1 = strchr(t0, '\t');
        char tag[64];
        size_t tlen = t1 ? (size_t)(t1 - t0) : strlen(t0);
        if (tlen >= sizeof(tag)) tlen = sizeof(tag) - 1;
        memcpy(tag, t0, tlen); tag[tlen] = '\0';
        int64_t st = t1 ? strtoll(t1 + 1, NULL, 10) : 0;
        const char* body = adb_c_cat_query_tag_status(c, tag, st, 100);
        cat_record_q(c, 5, st, 0, 0, 0, tag);
        return make_rows_resp(c->last_stats[0], body);
    }
    if (strncmp(line, "Q4_STATUS_AMT\t", 14) == 0) {
        char* e = NULL;
        int64_t st = strtoll(line + 14, &e, 10);
        int64_t lo = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        int64_t hi = (*e == '\t') ? strtoll(e + 1, &e, 10) : 0;
        int64_t tot = adb_c_cat_count_status_amt(c, st, lo, hi);
        cat_record_q(c, 6, st, lo, hi, 0, NULL);
        char b[64];
        snprintf(b, sizeof(b), "%lld\n", (long long)tot);
        return make_rows_resp(1, b);
    }
    return "";
}

/* --- v2-4 observation window accessors & per-writer sharded Delta append --- */

int64_t adb_c_cat_snap_tot(void* cp, int64_t tpl) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || tpl < 1 || tpl > 6) return 0;
    return c->snap_tot[tpl];
}
int64_t adb_c_cat_snap_unidx(void* cp, int64_t tpl) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || tpl < 1 || tpl > 6) return 0;
    return c->snap_unidx[tpl];
}
int64_t adb_c_cat_snap_scan_us(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    return (c && c->magic == ADB_CAT_MAGIC) ? c->snap_scan_us : 0;
}
int64_t adb_c_cat_snap_wall_ms(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    return (c && c->magic == ADB_CAT_MAGIC) ? c->snap_wall_ms : 0;
}
int64_t adb_c_cat_last_trigger(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    return (c && c->magic == ADB_CAT_MAGIC) ? c->last_trigger : 0;
}
int64_t adb_c_cat_take_max_query_us(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return 0;
    int64_t v = c->max_query_us;
    c->max_query_us = 0;
    return v;
}
int64_t adb_c_cat_tpl_sample_arg(void* cp, int64_t tpl, int64_t i) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || tpl < 1 || tpl > 6 || i < 0 || i > 4) return 0;
    return c->sample_args[tpl][i];
}
const char* adb_c_cat_tpl_sample_tag(void* cp, int64_t tpl) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || tpl < 1 || tpl > 6) return "web";
    return c->sample_tags[tpl][0] ? c->sample_tags[tpl] : "web";
}
void adb_c_cat_set_time_threshold(void* cp, int64_t ms) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return;
    if (ms > 0) c->time_threshold_ms = ms;
}

/* Per-writer shards: each writer appends into its own staging segment under a
 * per-shard mutex (writers on different shards never contend), then merges the
 * staged rows into the shared delta under the delta mutex, in arrival order of
 * the merge. Rows become visible to readers once merged; the server merges
 * before every read, so visibility matches the single-buffer delta. */
#define ADB_SHARDS 8
typedef struct adb_shard_set {
    adb_segment* owner;
    adb_segment* shards[ADB_SHARDS];
    pthread_mutex_t shard_mu[ADB_SHARDS];
    pthread_mutex_t merge_mu;
    uint64_t shard_rows[ADB_SHARDS];
    uint64_t merged_rows;
    struct adb_shard_set* next;
} adb_shard_set;

static adb_shard_set* g_shard_sets = NULL;
static pthread_mutex_t g_shard_sets_mu = PTHREAD_MUTEX_INITIALIZER;

static adb_shard_set* shard_set_for(adb_segment* owner, int create) {
    adb_shard_set* s;
    pthread_mutex_lock(&g_shard_sets_mu);
    for (s = g_shard_sets; s; s = s->next) if (s->owner == owner) break;
    if (!s && create) {
        s = (adb_shard_set*)calloc(1, sizeof(adb_shard_set));
        if (s) {
            s->owner = owner;
            pthread_mutex_init(&s->merge_mu, NULL);
            for (int i = 0; i < ADB_SHARDS; i++) pthread_mutex_init(&s->shard_mu[i], NULL);
            s->next = g_shard_sets;
            g_shard_sets = s;
        }
    }
    pthread_mutex_unlock(&g_shard_sets_mu);
    return s;
}

static void shard_merge_locked(adb_shard_set* s, int i) {
    adb_segment* sh = s->shards[i];
    adb_segment* d = s->owner;
    if (!sh || sh->nrows == 0 || !d || d->magic != ADB_SEG_MAGIC) return;
    for (uint32_t k = 0; k < sh->nrows; k++) {
        int32_t tc = sh->tag_codes[k];
        const char* tag = (tc >= 0 && (uint32_t)tc < sh->tag_dict_len) ? sh->tag_dict[tc] : "";
        adb_c_delta_push(d, sh->ids[k], sh->tss[k], sh->tenants[k], sh->statuses[k], sh->amounts[k], tag);
    }
    s->merged_rows += sh->nrows;
    sh->nrows = 0;
    sh->checksum = 0;
    sh->id_ordered = 1;
    sh->ts_ordered = 1;
}

int64_t adb_c_delta_push_csv_shard(void* dp, int64_t shard, const char* csv) {
    adb_segment* d = (adb_segment*)dp;
    if (!d || d->magic != ADB_SEG_MAGIC || !csv) return -1;
    int i = (int)(shard % ADB_SHARDS);
    if (i < 0) i += ADB_SHARDS;
    adb_shard_set* s = shard_set_for(d, 1);
    if (!s) return -1;
    pthread_mutex_lock(&s->shard_mu[i]);
    if (!s->shards[i]) s->shards[i] = (adb_segment*)adb_c_delta_new(1024);
    int64_t added = s->shards[i] ? adb_c_delta_push_csv(s->shards[i], csv) : -1;
    if (added > 0) s->shard_rows[i] += (uint64_t)added;
    pthread_mutex_unlock(&s->shard_mu[i]);
    /* Merge this writer's staged rows into the shared delta under the delta mutex. */
    pthread_mutex_lock(&s->merge_mu);
    pthread_mutex_lock(&s->shard_mu[i]);
    shard_merge_locked(s, i);
    pthread_mutex_unlock(&s->shard_mu[i]);
    pthread_mutex_unlock(&s->merge_mu);
    return added;
}

int64_t adb_c_delta_merge_shards(void* dp) {
    adb_segment* d = (adb_segment*)dp;
    if (!d || d->magic != ADB_SEG_MAGIC) return 0;
    adb_shard_set* s = shard_set_for(d, 0);
    if (!s) return 0;
    int64_t merged = 0;
    pthread_mutex_lock(&s->merge_mu);
    for (int i = 0; i < ADB_SHARDS; i++) {
        pthread_mutex_lock(&s->shard_mu[i]);
        if (s->shards[i]) merged += s->shards[i]->nrows;
        shard_merge_locked(s, i);
        pthread_mutex_unlock(&s->shard_mu[i]);
    }
    pthread_mutex_unlock(&s->merge_mu);
    return merged;
}

int64_t adb_c_delta_shard_rows(void* dp, int64_t shard) {
    adb_segment* d = (adb_segment*)dp;
    if (!d || d->magic != ADB_SEG_MAGIC) return 0;
    adb_shard_set* s = shard_set_for(d, 0);
    if (!s) return 0;
    if (shard < 0) return (int64_t)s->merged_rows;
    return (int64_t)s->shard_rows[shard % ADB_SHARDS];
}

/* v2-4 low-overhead insert: one protocol line carries the whole batch.
 * Format: INS\t<shard>\t<id,ts,tenant,status,amount,tag;id,ts,...>
 * Appends through the writer's shard and merges into the shared delta.
 * Returns "OK\t<added>\t<delta_rows>" or "" if the line is not an INS command. */
const char* adb_c_cat_insert_line(void* cp, const char* line) {
    static char resp[96];
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || !line || strncmp(line, "INS\t", 4) != 0) return "";
    if (!c->delta) return "ERR\tno-delta";
    char* e = NULL;
    long shard = strtol(line + 4, &e, 10);
    const char* body = (e && *e == '\t') ? e + 1 : (e ? e : line + 4);
    size_t blen = strlen(body);
    char* csv = (char*)malloc(blen + 2);
    if (!csv) return "ERR\toom";
    for (size_t i = 0; i < blen; i++) csv[i] = (body[i] == ';') ? '\n' : body[i];
    csv[blen] = '\n';
    csv[blen + 1] = '\0';
    uint32_t prev_nrows = c->delta->nrows;
    int64_t added = adb_c_delta_push_csv_shard(c->delta, (int64_t)shard, csv);
    free(csv);
    if (added > 0 && c->wal) {
        extern int64_t adb_c_wal_append_seg(void* wp, void* sp, int64_t start_row, int64_t nrows);
        adb_c_wal_append_seg(c->wal, c->delta, (int64_t)prev_nrows, added);
    }
    snprintf(resp, sizeof(resp), "OK\t%lld\t%u\n",
             (long long)added, c->delta ? c->delta->nrows : 0);
    return resp;
}

/* 0 = not handled, 1 = response already written, 2 = delta needs Aura freeze,
 * 3 = insert handled; Aura displays the saved response so insert timing stays unchanged. */
static const char* g_exec_saved = "";

int64_t adb_c_cat_exec_status(void* cp, const char* line) {
    const char* r = adb_c_cat_exec_line(cp, line);
    if (!r || r[0] == '\0') return 0;
    if (r[0] == 'F' && strncmp(r, "FREEZE", 6) == 0) return 2;
    int64_t decide = adb_c_cat_should_decide(cp) ? 4 : 0;
    if (line && strncmp(line, "INS	", 4) == 0) {
        g_exec_saved = r;
        return 3 + decide;
    }
    fputs(r, stdout);
    fflush(stdout);
    return 1 + decide;
}

const char* adb_c_cat_exec_saved(void) {
    return g_exec_saved ? g_exec_saved : "";
}

static int64_t g_line_from_reader = 0;
static char* g_line_buf = NULL;
static size_t g_line_cap = 0;
static char* g_line_saved = NULL;

static int read_stdin_line(void) {
    size_t len = 0;
    if (g_line_cap < 4096) {
        char* nb = (char*)realloc(g_line_buf, 8192);
        if (!nb) return -1;
        g_line_buf = nb;
        g_line_cap = 8192;
    }
    g_line_buf[0] = '\0';
    for (;;) {
        if (!fgets(g_line_buf + len, (int)(g_line_cap - len), stdin)) {
            if (len == 0) return -1;
            break;
        }
        len += strlen(g_line_buf + len);
        if (len > 0 && g_line_buf[len - 1] == '\n') {
            len--;
            break;
        }
        if (len + 1 >= g_line_cap) {
            size_t ncap = g_line_cap * 2;
            char* nb = (char*)realloc(g_line_buf, ncap);
            if (!nb) return -1;
            g_line_buf = nb;
            g_line_cap = ncap;
        } else {
            break;
        }
    }
    if (len > 0 && g_line_buf[len - 1] == '\r') len--;
    g_line_buf[len] = '\0';
    g_line_saved = g_line_buf;
    return (int)len;
}


int64_t adb_c_cat_schedule_amount_sort(void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return 0;
    int64_t n = 0;
    for (uint32_t i = 0; i < c->len; i++) {
        adb_crack_index* ck = c->entries[i].crack[COL_AMOUNT];
        if (!ck || ck->sorted) continue;
        int st = __atomic_load_n(&ck->sort_state, __ATOMIC_ACQUIRE);
        if (st == 2) {
            crack_try_publish_sort(ck);
        } else if (st == 0) {
            crack_enqueue_sort(ck, c->entries[i].seg);
            n++;
        }
    }
    return n;
}

int64_t adb_c_cat_read_exec_status(void* cp) {
    g_line_from_reader = 1;
    /* Standard C11 1-byte pushback: leave INS/INSERT lines on Aura read-line
     * so concurrent write pacing stays comparable to baseline. */
    int c0 = fgetc(stdin);
    if (c0 == EOF) return -1;
    ungetc(c0, stdin);
    if (c0 == 'I') return 9;
    int n = read_stdin_line();
    if (n < 0) return -1;
    if (n == 0) return 8;
    return adb_c_cat_exec_status(cp, g_line_buf);
}

const char* adb_c_cat_saved_line(void) {
    return g_line_saved ? g_line_saved : "";
}

int64_t adb_c_cat_line_from_reader(void) {
    return g_line_from_reader;
}

/* ============================================================================
 * Append-Only Binary WAL Persistence (CRC32 + off/normal/full sync + Recovery)
 * ============================================================================ */

#define ADB_WAL_FILE_MAGIC 0x41444257u /* 'ADBW' */
#define ADB_WAL_REC_MAGIC  0x52454331u /* 'REC1' */
#define ADB_WAL_VERSION    1u
#define ADB_WAL_REC_BATCH  1u
#define ADB_WAL_HDR_SIZE   16u
#define ADB_WAL_RHDR_SIZE  24u
#define ADB_WAL_STRUCT_MAGIC 0x57414C31u /* 'WAL1' */

static uint32_t g_crc32_tab[256];
static int g_crc32_init = 0;

static void adb_crc32_init(void) {
    if (g_crc32_init) return;
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        g_crc32_tab[i] = c;
    }
    g_crc32_init = 1;
}

static uint32_t adb_crc32(const uint8_t* data, size_t len) {
    adb_crc32_init();
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++) {
        c = g_crc32_tab[(c ^ data[i]) & 0xFFu] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFu;
}

static inline void wal_put_u16(uint8_t* p, uint16_t v) { memcpy(p, &v, 2); }
static inline void wal_put_u32(uint8_t* p, uint32_t v) { memcpy(p, &v, 4); }
static inline void wal_put_u64(uint8_t* p, uint64_t v) { memcpy(p, &v, 8); }
static inline void wal_put_i32(uint8_t* p, int32_t v)  { memcpy(p, &v, 4); }
static inline void wal_put_i64(uint8_t* p, int64_t v)  { memcpy(p, &v, 8); }

static inline uint16_t wal_get_u16(const uint8_t* p) { uint16_t v; memcpy(&v, p, 2); return v; }
static inline uint32_t wal_get_u32(const uint8_t* p) { uint32_t v; memcpy(&v, p, 4); return v; }
static inline uint64_t wal_get_u64(const uint8_t* p) { uint64_t v; memcpy(&v, p, 8); return v; }
static inline int32_t  wal_get_i32(const uint8_t* p) { int32_t v;  memcpy(&v, p, 4); return v; }
static inline int64_t  wal_get_i64(const uint8_t* p) { int64_t v;  memcpy(&v, p, 8); return v; }

static int64_t wal_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

static int wal_write_all(int fd, const uint8_t* buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, buf + off, len - off);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        off += (size_t)w;
    }
    return 0;
}

static int wal_read_exact(int fd, uint8_t* buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t r = read(fd, buf + off, len - off);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return 0; /* EOF / partial */
        off += (size_t)r;
    }
    return 1;
}

static void wal_mkdir_parent(const char* path) {
    if (!path) return;
    size_t n = strlen(path);
    char* tmp = (char*)malloc(n + 1);
    if (!tmp) return;
    memcpy(tmp, path, n + 1);
    for (size_t i = 1; i < n; i++) {
        if (tmp[i] == '/') {
            tmp[i] = '\0';
            mkdir(tmp, 0755);
            tmp[i] = '/';
        }
    }
    free(tmp);
}

typedef struct adb_wal {
    uint32_t        magic;
    int             fd;
    int             sync_mode; /* 0=off, 1=normal, 2=full */
    uint64_t        lsn;
    uint64_t        bytes_written;
    uint64_t        sync_count;
    uint64_t        rows_logged;
    uint64_t        bytes_since_sync;
    int64_t         last_sync_ms;
    uint64_t        truncated_tail_bytes;
    pthread_mutex_t mu;
    uint8_t*        wbuf;
    size_t          wbuf_cap;
} adb_wal;

void adb_c_cat_set_wal(void* cp, void* wp) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return;
    c->wal = wp;
}

static int wal_reserve_buf(adb_wal* w, size_t need) {
    if (need <= w->wbuf_cap) return 0;
    size_t ncap = w->wbuf_cap ? w->wbuf_cap * 2 : 65536;
    while (ncap < need) ncap *= 2;
    uint8_t* nb = (uint8_t*)realloc(w->wbuf, ncap);
    if (!nb) return -1;
    w->wbuf = nb;
    w->wbuf_cap = ncap;
    return 0;
}

void* adb_c_wal_open(const char* path, int64_t sync_mode) {
    if (!path || path[0] == '\0') return NULL;
    wal_mkdir_parent(path);
    int fd = open(path, O_RDWR | O_CREAT, 0644);
    if (fd < 0) return NULL;

    adb_wal* w = (adb_wal*)calloc(1, sizeof(adb_wal));
    if (!w) { close(fd); return NULL; }
    w->magic = ADB_WAL_STRUCT_MAGIC;
    w->fd = fd;
    w->sync_mode = (sync_mode <= 0) ? 0 : (sync_mode >= 2 ? 2 : 1);
    w->last_sync_ms = wal_now_ms();
    pthread_mutex_init(&w->mu, NULL);

    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        pthread_mutex_destroy(&w->mu);
        free(w);
        return NULL;
    }

    if (st.st_size == 0) {
        uint8_t hdr[ADB_WAL_HDR_SIZE];
        memset(hdr, 0, sizeof(hdr));
        wal_put_u32(hdr + 0, ADB_WAL_FILE_MAGIC);
        wal_put_u32(hdr + 4, ADB_WAL_VERSION);
        if (wal_write_all(fd, hdr, sizeof(hdr)) != 0) {
            close(fd);
            pthread_mutex_destroy(&w->mu);
            free(w);
            return NULL;
        }
        w->bytes_written = sizeof(hdr);
        if (w->sync_mode >= 1) {
            if (fdatasync(fd) == 0) w->sync_count++;
        }
    } else {
        /* Validate header & scan to last valid record, truncating any torn tail */
        lseek(fd, 0, SEEK_SET);
        uint8_t hdr[ADB_WAL_HDR_SIZE];
        if (wal_read_exact(fd, hdr, sizeof(hdr)) != 1 ||
            wal_get_u32(hdr + 0) != ADB_WAL_FILE_MAGIC ||
            wal_get_u32(hdr + 4) != ADB_WAL_VERSION) {
            close(fd);
            pthread_mutex_destroy(&w->mu);
            free(w);
            return NULL;
        }
        off_t valid_end = ADB_WAL_HDR_SIZE;
        uint64_t max_lsn = 0;
        uint8_t* tmp = NULL;
        size_t tmp_cap = 0;
        for (;;) {
            uint8_t rh[ADB_WAL_RHDR_SIZE];
            int rr = wal_read_exact(fd, rh, sizeof(rh));
            if (rr != 1) break;
            uint32_t rmagic = wal_get_u32(rh + 0);
            uint32_t rtype = wal_get_u32(rh + 4);
            uint32_t plen = wal_get_u32(rh + 8);
            uint32_t rcrc = wal_get_u32(rh + 12);
            uint64_t rlsn = wal_get_u64(rh + 16);
            if (rmagic != ADB_WAL_REC_MAGIC || rtype != ADB_WAL_REC_BATCH || plen < 4 || plen > (128u << 20)) {
                break;
            }
            if (plen > tmp_cap) {
                uint8_t* nt = (uint8_t*)realloc(tmp, plen);
                if (!nt) break;
                tmp = nt;
                tmp_cap = plen;
            }
            if (wal_read_exact(fd, tmp, plen) != 1) break;
            if (adb_crc32(tmp, plen) != rcrc) break;
            valid_end += (off_t)(ADB_WAL_RHDR_SIZE + plen);
            if (rlsn > max_lsn) max_lsn = rlsn;
        }
        free(tmp);
        if (st.st_size > valid_end) {
            w->truncated_tail_bytes = (uint64_t)(st.st_size - valid_end);
            if (ftruncate(fd, valid_end) != 0) { /* best effort */ }
        }
        lseek(fd, valid_end, SEEK_SET);
        w->lsn = max_lsn;
        w->bytes_written = (uint64_t)valid_end;
    }
    return w;
}

static int wal_commit_locked(adb_wal* w, size_t payload_len, uint32_t nrows) {
    uint32_t crc = adb_crc32(w->wbuf + ADB_WAL_RHDR_SIZE, payload_len);
    uint64_t lsn = ++w->lsn;
    wal_put_u32(w->wbuf + 0, ADB_WAL_REC_MAGIC);
    wal_put_u32(w->wbuf + 4, ADB_WAL_REC_BATCH);
    wal_put_u32(w->wbuf + 8, (uint32_t)payload_len);
    wal_put_u32(w->wbuf + 12, crc);
    wal_put_u64(w->wbuf + 16, lsn);
    size_t total = ADB_WAL_RHDR_SIZE + payload_len;
    if (wal_write_all(w->fd, w->wbuf, total) != 0) return -1;
    w->bytes_written += (uint64_t)total;
    w->bytes_since_sync += (uint64_t)total;
    w->rows_logged += (uint64_t)nrows;
    if (w->sync_mode == 2) {
        if (fdatasync(w->fd) != 0) return -1;
        w->sync_count++;
        w->bytes_since_sync = 0;
        w->last_sync_ms = wal_now_ms();
    } else if (w->sync_mode == 1) {
        int64_t now = wal_now_ms();
        if (w->bytes_since_sync >= (1024u * 1024u) || (now - w->last_sync_ms) >= 200) {
            if (fdatasync(w->fd) != 0) return -1;
            w->sync_count++;
            w->bytes_since_sync = 0;
            w->last_sync_ms = now;
        }
    }
    return 0;
}

int64_t adb_c_wal_append_row(void* wp, int64_t id, int64_t ts, int64_t tenant,
                             int64_t status, int64_t amount, const char* tag) {
    adb_wal* w = (adb_wal*)wp;
    if (!w || w->magic != ADB_WAL_STRUCT_MAGIC) return -1;
    size_t tlen = tag ? strlen(tag) : 0;
    if (tlen > 65535) tlen = 65535;
    size_t plen = 4 + 34 + tlen;
    pthread_mutex_lock(&w->mu);
    if (wal_reserve_buf(w, ADB_WAL_RHDR_SIZE + plen) != 0) {
        pthread_mutex_unlock(&w->mu);
        return -1;
    }
    uint8_t* p = w->wbuf + ADB_WAL_RHDR_SIZE;
    wal_put_u32(p, 1u); p += 4;
    wal_put_i64(p, id); p += 8;
    wal_put_i64(p, ts); p += 8;
    wal_put_i32(p, (int32_t)tenant); p += 4;
    wal_put_i32(p, (int32_t)status); p += 4;
    wal_put_i64(p, amount); p += 8;
    wal_put_u16(p, (uint16_t)tlen); p += 2;
    if (tlen > 0) memcpy(p, tag, tlen);
    int rc = wal_commit_locked(w, plen, 1u);
    pthread_mutex_unlock(&w->mu);
    return (rc == 0) ? 1 : -1;
}

int64_t adb_c_wal_append_seg(void* wp, void* sp, int64_t start_row, int64_t nrows_in) {
    adb_wal* w = (adb_wal*)wp;
    adb_segment* seg = (adb_segment*)sp;
    if (!w || w->magic != ADB_WAL_STRUCT_MAGIC || !seg || seg->magic != ADB_SEG_MAGIC) return -1;
    if (start_row < 0 || nrows_in <= 0) return 0;
    uint32_t s0 = (uint32_t)start_row;
    if (s0 >= seg->nrows) return 0;
    uint32_t nr = (uint32_t)nrows_in;
    if (s0 + nr > seg->nrows) nr = seg->nrows - s0;
    if (nr == 0) return 0;

    /* Compute exact payload size */
    size_t plen = 4;
    for (uint32_t i = s0; i < s0 + nr; i++) {
        int32_t tc = seg_tag_at(seg, i);
        size_t tlen = (tc >= 0 && (uint32_t)tc < seg->tag_dict_len) ? seg->tag_lens[tc] : 0;
        if (tlen > 65535) tlen = 65535;
        plen += 34 + tlen;
    }

    pthread_mutex_lock(&w->mu);
    if (wal_reserve_buf(w, ADB_WAL_RHDR_SIZE + plen) != 0) {
        pthread_mutex_unlock(&w->mu);
        return -1;
    }
    adb_seg_pin_ensure_mask(seg, 0x3Fu);
    uint8_t* p = w->wbuf + ADB_WAL_RHDR_SIZE;
    wal_put_u32(p, nr); p += 4;
    for (uint32_t i = s0; i < s0 + nr; i++) {
        int32_t tc = seg_tag_at(seg, i);
        const char* tag = (tc >= 0 && (uint32_t)tc < seg->tag_dict_len) ? seg->tag_dict[tc] : "";
        size_t tlen = (tc >= 0 && (uint32_t)tc < seg->tag_dict_len) ? seg->tag_lens[tc] : 0;
        if (tlen > 65535) tlen = 65535;
        wal_put_i64(p, seg_id_at(seg, i)); p += 8;
        wal_put_i64(p, seg_ts_at(seg, i)); p += 8;
        wal_put_i32(p, seg_ten_at(seg, i)); p += 4;
        wal_put_i32(p, seg_st_at(seg, i)); p += 4;
        wal_put_i64(p, seg_amt_at(seg, i)); p += 8;
        wal_put_u16(p, (uint16_t)tlen); p += 2;
        if (tlen > 0) { memcpy(p, tag, tlen); p += tlen; }
    }
    adb_seg_unpin_mask(seg, 0x3Fu);
    int rc = wal_commit_locked(w, plen, nr);
    pthread_mutex_unlock(&w->mu);
    return (rc == 0) ? (int64_t)nr : -1;
}

int64_t adb_c_wal_sync(void* wp) {
    adb_wal* w = (adb_wal*)wp;
    if (!w || w->magic != ADB_WAL_STRUCT_MAGIC) return -1;
    pthread_mutex_lock(&w->mu);
    int rc = fdatasync(w->fd);
    if (rc == 0) {
        w->sync_count++;
        w->bytes_since_sync = 0;
        w->last_sync_ms = wal_now_ms();
    }
    pthread_mutex_unlock(&w->mu);
    return (rc == 0) ? 0 : -1;
}

int64_t adb_c_wal_stat_at(void* wp, int64_t slot) {
    adb_wal* w = (adb_wal*)wp;
    if (!w || w->magic != ADB_WAL_STRUCT_MAGIC) return 0;
    switch (slot) {
        case 0: return (int64_t)w->lsn;
        case 1: return (int64_t)w->bytes_written;
        case 2: return (int64_t)w->sync_count;
        case 3: return (int64_t)w->rows_logged;
        case 4: return (int64_t)w->sync_mode;
        case 5: return (int64_t)w->truncated_tail_bytes;
        default: return 0;
    }
}

void adb_c_wal_close(void* wp) {
    adb_wal* w = (adb_wal*)wp;
    if (!w) return;
    if (w->magic == ADB_WAL_STRUCT_MAGIC) {
        pthread_mutex_lock(&w->mu);
        if (w->sync_mode >= 1 && w->bytes_since_sync > 0) {
            if (fdatasync(w->fd) == 0) {
                w->sync_count++;
                w->bytes_since_sync = 0;
            }
        }
        close(w->fd);
        free(w->wbuf);
        w->wbuf = NULL;
        w->magic = 0;
        pthread_mutex_unlock(&w->mu);
        pthread_mutex_destroy(&w->mu);
    }
    free(w);
}

/* Replay WAL file into compacted segments of chunk_sz rows (crash-safe: stops at torn/corrupt tail) */
void* adb_c_wal_replay(const char* path, int64_t chunk_in) {
    if (!path || chunk_in <= 0 || chunk_in > 4194304) return NULL;
    int fd = open(path, O_RDONLY);
    if (fd < 0) return NULL;
    uint8_t hdr[ADB_WAL_HDR_SIZE];
    if (wal_read_exact(fd, hdr, sizeof(hdr)) != 1 ||
        wal_get_u32(hdr + 0) != ADB_WAL_FILE_MAGIC ||
        wal_get_u32(hdr + 4) != ADB_WAL_VERSION) {
        close(fd);
        return NULL;
    }

    uint32_t chunk_sz = (uint32_t)chunk_in;
    adb_seg_list* list = (adb_seg_list*)calloc(1, sizeof(adb_seg_list));
    if (!list) { close(fd); return NULL; }
    size_t cap = 32;
    list->items = (adb_segment**)malloc(cap * sizeof(adb_segment*));
    if (!list->items) { free(list); close(fd); return NULL; }

    adb_segment* cur = NULL;
    uint8_t* pbuf = NULL;
    size_t pbuf_cap = 0;

    for (;;) {
        uint8_t rh[ADB_WAL_RHDR_SIZE];
        if (wal_read_exact(fd, rh, sizeof(rh)) != 1) break;
        uint32_t rmagic = wal_get_u32(rh + 0);
        uint32_t rtype = wal_get_u32(rh + 4);
        uint32_t plen = wal_get_u32(rh + 8);
        uint32_t rcrc = wal_get_u32(rh + 12);
        if (rmagic != ADB_WAL_REC_MAGIC || rtype != ADB_WAL_REC_BATCH || plen < 4 || plen > (128u << 20)) break;
        if (plen > pbuf_cap) {
            uint8_t* nb = (uint8_t*)realloc(pbuf, plen);
            if (!nb) goto fail_replay;
            pbuf = nb;
            pbuf_cap = plen;
        }
        if (wal_read_exact(fd, pbuf, plen) != 1) break;
        if (adb_crc32(pbuf, plen) != rcrc) break;

        const uint8_t* p = pbuf;
        const uint8_t* end = pbuf + plen;
        uint32_t nr = wal_get_u32(p); p += 4;
        for (uint32_t r = 0; r < nr; r++) {
            if ((size_t)(end - p) < 34) break;
            int64_t id = wal_get_i64(p); p += 8;
            int64_t ts = wal_get_i64(p); p += 8;
            int32_t ten = wal_get_i32(p); p += 4;
            int32_t st = wal_get_i32(p); p += 4;
            int64_t amt = wal_get_i64(p); p += 8;
            uint16_t tlen = wal_get_u16(p); p += 2;
            if ((size_t)(end - p) < tlen) break;
            const char* tag = (const char*)p;
            p += tlen;

            if (!cur || cur->nrows >= chunk_sz) {
                if (cur) adb_seg_compute_meta(cur);
                cur = alloc_seg_with_cap(chunk_sz);
                if (!cur) goto fail_replay;
                if (list->len >= cap) {
                    cap *= 2;
                    adb_segment** ni = (adb_segment**)realloc(list->items, cap * sizeof(adb_segment*));
                    if (!ni) { adb_seg_finalizer(cur); goto fail_replay; }
                    list->items = ni;
                }
                list->items[list->len++] = cur;
            }
            int32_t tc = adb_intern_tag(&cur->tag_dict, &cur->tag_lens, &cur->tag_dict_len, &cur->tag_dict_cap, tag, tlen);
            if (tc < 0) goto fail_replay;
            uint32_t idx = cur->nrows++;
            cur->ids[idx] = id;
            cur->tss[idx] = ts;
            cur->tenants[idx] = ten;
            cur->statuses[idx] = st;
            cur->amounts[idx] = amt;
            cur->tag_codes[idx] = tc;
        }
    }
    if (cur) adb_seg_compute_meta(cur);
    free(pbuf);
    close(fd);
    adb_maybe_trim(1);
    return list;

fail_replay:
    free(pbuf);
    for (size_t k = 0; k < list->len; k++) adb_seg_finalizer(list->items[k]);
    free(list->items);
    free(list);
    close(fd);
    return NULL;
}

int64_t adb_c_wal_append_raw(const char* path, const char* bytes) {
    if (!path || !bytes) return -1;
    int fd = open(path, O_WRONLY | O_APPEND);
    if (fd < 0) return -1;
    size_t n = strlen(bytes);
    int rc = wal_write_all(fd, (const uint8_t*)bytes, n);
    close(fd);
    return (rc == 0) ? (int64_t)n : -1;
}

/* ============================================================================
 * Disk-Backed Immutable Segments, Bounded LRU Column Cache, Manifest & WAL Checkpoint
 * ============================================================================ */

static int64_t g_manifest_last_lsn = 0;

int64_t adb_c_cat_set_cache_budget(void* cp, int64_t budget_bytes) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC) return -1;
    size_t b = (budget_bytes > 0) ? (size_t)budget_bytes : 0;
    if (!c->cache) {
        c->cache = adb_cache_new(b);
        if (!c->cache) return -1;
    } else {
        pthread_mutex_lock(&c->cache->mu);
        c->cache->budget_bytes = b;
        adb_cache_evict_locked(c->cache, 0);
        pthread_mutex_unlock(&c->cache->mu);
    }
    return 0;
}

int64_t adb_c_cat_cache_stat(void* cp, int64_t slot) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!c || c->magic != ADB_CAT_MAGIC || !c->cache) return 0;
    adb_col_cache* cc = c->cache;
    pthread_mutex_lock(&cc->mu);
    int64_t v = 0;
    switch (slot) {
        case 0: v = (int64_t)cc->budget_bytes; break;
        case 1: v = (int64_t)cc->used_bytes; break;
        case 2: v = (int64_t)cc->peak_used_bytes; break;
        case 3: v = (int64_t)cc->hits; break;
        case 4: v = (int64_t)cc->misses; break;
        case 5: v = (int64_t)cc->evictions; break;
        case 6: v = (int64_t)cc->evicted_bytes; break;
        case 7: v = (int64_t)cc->pread_ops; break;
        case 8: v = (int64_t)cc->pread_bytes; break;
        case 9: v = (int64_t)cc->flush_segs; break;
        case 10: v = (int64_t)cc->flush_bytes; break;
        case 11: {
            int64_t rc = 0;
            for (uint32_t i = 0; i < c->len; i++) {
                adb_segment* seg = c->entries[i].seg;
                if (!seg) continue;
                for (int k = 0; k < 6; k++) {
                    if (seg->col_resident[k] && seg->col_len[k] > 0) rc++;
                }
            }
            v = rc;
            break;
        }
        default: v = 0; break;
    }
    pthread_mutex_unlock(&cc->mu);
    return v;
}

int64_t adb_c_seg_flush_disk(void* sp, void* cp, const char* seg_path, int64_t seg_id, int64_t sync_mode) {
    adb_segment* seg = (adb_segment*)sp;
    adb_catalog* c = (adb_catalog*)cp;
    adb_col_cache* cc = (c && c->magic == ADB_CAT_MAGIC) ? c->cache : NULL;
    return adb_seg_flush_to_disk(seg, cc, seg_path, (uint64_t)seg_id, (int)sync_mode);
}

void* adb_c_seg_open_disk(const char* seg_path, void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    adb_col_cache* cc = (c && c->magic == ADB_CAT_MAGIC) ? c->cache : NULL;
    return adb_seg_open_from_disk(seg_path, cc);
}

int64_t adb_c_seg_disk_id(void* sp) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    return (int64_t)seg->disk_seg_id;
}

int64_t adb_c_manifest_save(const char* dir_path, void* cp, int64_t checkpoint_lsn, int64_t sync_mode) {
    adb_catalog* c = (adb_catalog*)cp;
    if (!dir_path || !c || c->magic != ADB_CAT_MAGIC) return -1;
    mkdir(dir_path, 0755);

    uint32_t n_disk = 0;
    for (uint32_t i = 0; i < c->len; i++) {
        if (c->entries[i].seg && c->entries[i].seg->on_disk) n_disk++;
    }

    size_t dlen = strlen(dir_path);
    char* mpath = (char*)malloc(dlen + 32);
    char* tpath = (char*)malloc(dlen + 36);
    if (!mpath || !tpath) { free(mpath); free(tpath); return -1; }
    snprintf(mpath, dlen + 32, "%s/manifest.bin", dir_path);
    snprintf(tpath, dlen + 36, "%s/manifest.bin.tmp", dir_path);

    size_t total = 24 + (size_t)n_disk * 8;
    uint8_t* buf = (uint8_t*)calloc(1, total);
    if (!buf) { free(mpath); free(tpath); return -1; }

    adb_put_u32(buf + 0, ADB_MAN_FILE_MAGIC);
    adb_put_u32(buf + 4, ADB_MAN_FILE_VER);
    adb_put_u64(buf + 8, (uint64_t)checkpoint_lsn);
    adb_put_u32(buf + 16, n_disk);
    adb_put_u32(buf + 20, 0);
    uint32_t idx = 0;
    for (uint32_t i = 0; i < c->len; i++) {
        if (c->entries[i].seg && c->entries[i].seg->on_disk) {
            adb_put_u64(buf + 24 + (size_t)idx * 8, c->entries[i].seg->disk_seg_id);
            idx++;
        }
    }
    uint32_t crc = adb_crc32_buf(buf, total);
    adb_put_u32(buf + 20, crc);

    int fd = open(tpath, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { free(buf); free(mpath); free(tpath); return -1; }
    int wrc = adb_write_all_fd(fd, buf, total);
    if (wrc == 0 && sync_mode >= 1) wrc = fdatasync(fd);
    close(fd);
    free(buf);
    if (wrc != 0 || rename(tpath, mpath) != 0) {
        unlink(tpath);
        free(mpath); free(tpath);
        return -1;
    }
    free(mpath); free(tpath);
    return (int64_t)n_disk;
}

void* adb_c_manifest_load_segs(const char* dir_path, void* cp) {
    adb_catalog* c = (adb_catalog*)cp;
    adb_col_cache* cc = (c && c->magic == ADB_CAT_MAGIC) ? c->cache : NULL;
    g_manifest_last_lsn = 0;
    if (!dir_path) return NULL;
    size_t dlen = strlen(dir_path);
    char* mpath = (char*)malloc(dlen + 32);
    if (!mpath) return NULL;
    snprintf(mpath, dlen + 32, "%s/manifest.bin", dir_path);
    int fd = open(mpath, O_RDONLY);
    free(mpath);
    if (fd < 0) return NULL;

    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size < 24) { close(fd); return NULL; }
    uint8_t* buf = (uint8_t*)malloc((size_t)st.st_size);
    if (!buf) { close(fd); return NULL; }
    if (adb_pread_all_fd(fd, buf, (size_t)st.st_size, 0) != 0) { free(buf); close(fd); return NULL; }
    close(fd);

    if (adb_get_u32(buf + 0) != ADB_MAN_FILE_MAGIC ||
        adb_get_u32(buf + 4) != ADB_MAN_FILE_VER) {
        free(buf); return NULL;
    }
    uint32_t stored_crc = adb_get_u32(buf + 20);
    adb_put_u32(buf + 20, 0);
    if (adb_crc32_buf(buf, (size_t)st.st_size) != stored_crc) { free(buf); return NULL; }

    uint64_t ckpt_lsn = adb_get_u64(buf + 8);
    uint32_t n_segs = adb_get_u32(buf + 16);
    if ((size_t)st.st_size < 24 + (size_t)n_segs * 8) { free(buf); return NULL; }

    adb_seg_list* list = (adb_seg_list*)calloc(1, sizeof(adb_seg_list));
    if (!list) { free(buf); return NULL; }
    if (n_segs > 0) {
        list->items = (adb_segment**)malloc((size_t)n_segs * sizeof(adb_segment*));
        if (!list->items) { free(list); free(buf); return NULL; }
    }
    char* spath = (char*)malloc(dlen + 64);
    if (!spath) { free(list->items); free(list); free(buf); return NULL; }

    for (uint32_t i = 0; i < n_segs; i++) {
        uint64_t sid = adb_get_u64(buf + 24 + (size_t)i * 8);
        snprintf(spath, dlen + 64, "%s/seg_%llu.seg", dir_path, (unsigned long long)sid);
        adb_segment* seg = adb_seg_open_from_disk(spath, cc);
        if (!seg) {
            for (size_t k = 0; k < list->len; k++) adb_seg_finalizer(list->items[k]);
            free(list->items); free(list); free(spath); free(buf);
            return NULL;
        }
        list->items[list->len++] = seg;
    }
    free(spath);
    free(buf);
    g_manifest_last_lsn = (int64_t)ckpt_lsn;
    return list;
}

int64_t adb_c_manifest_last_lsn(void) {
    return g_manifest_last_lsn;
}

int64_t adb_c_wal_checkpoint(void* wp) {
    adb_wal* w = (adb_wal*)wp;
    if (!w || w->magic != ADB_WAL_STRUCT_MAGIC) return -1;
    pthread_mutex_lock(&w->mu);
    uint64_t ckpt_lsn = w->lsn;
    if (ftruncate(w->fd, ADB_WAL_HDR_SIZE) != 0) {
        pthread_mutex_unlock(&w->mu);
        return -1;
    }
    lseek(w->fd, ADB_WAL_HDR_SIZE, SEEK_SET);
    w->bytes_written = ADB_WAL_HDR_SIZE;
    w->bytes_since_sync = 0;
    if (w->sync_mode >= 1) {
        if (fdatasync(w->fd) == 0) w->sync_count++;
    }
    pthread_mutex_unlock(&w->mu);
    return (int64_t)ckpt_lsn;
}

void* adb_c_wal_replay_after(const char* path, int64_t chunk_in, int64_t after_lsn) {
    if (!path || chunk_in <= 0 || chunk_in > 4194304) return NULL;
    int fd = open(path, O_RDONLY);
    if (fd < 0) return NULL;
    uint8_t hdr[ADB_WAL_HDR_SIZE];
    if (wal_read_exact(fd, hdr, sizeof(hdr)) != 1 ||
        wal_get_u32(hdr + 0) != ADB_WAL_FILE_MAGIC ||
        wal_get_u32(hdr + 4) != ADB_WAL_VERSION) {
        close(fd);
        return NULL;
    }

    uint32_t chunk_sz = (uint32_t)chunk_in;
    adb_seg_list* list = (adb_seg_list*)calloc(1, sizeof(adb_seg_list));
    if (!list) { close(fd); return NULL; }
    size_t cap = 32;
    list->items = (adb_segment**)malloc(cap * sizeof(adb_segment*));
    if (!list->items) { free(list); close(fd); return NULL; }

    adb_segment* cur = NULL;
    uint8_t* pbuf = NULL;
    size_t pbuf_cap = 0;

    for (;;) {
        uint8_t rh[ADB_WAL_RHDR_SIZE];
        if (wal_read_exact(fd, rh, sizeof(rh)) != 1) break;
        uint32_t rmagic = wal_get_u32(rh + 0);
        uint32_t rtype = wal_get_u32(rh + 4);
        uint32_t plen = wal_get_u32(rh + 8);
        uint32_t rcrc = wal_get_u32(rh + 12);
        uint64_t rlsn = wal_get_u64(rh + 16);
        if (rmagic != ADB_WAL_REC_MAGIC || rtype != ADB_WAL_REC_BATCH || plen < 4 || plen > (128u << 20)) break;
        if (plen > pbuf_cap) {
            uint8_t* nb = (uint8_t*)realloc(pbuf, plen);
            if (!nb) goto fail_ra;
            pbuf = nb;
            pbuf_cap = plen;
        }
        if (wal_read_exact(fd, pbuf, plen) != 1) break;
        if (adb_crc32(pbuf, plen) != rcrc) break;
        if (after_lsn > 0 && rlsn <= (uint64_t)after_lsn) continue;

        const uint8_t* p = pbuf;
        const uint8_t* end = pbuf + plen;
        uint32_t nr = wal_get_u32(p); p += 4;
        for (uint32_t r = 0; r < nr; r++) {
            if ((size_t)(end - p) < 34) break;
            int64_t id = wal_get_i64(p); p += 8;
            int64_t ts = wal_get_i64(p); p += 8;
            int32_t ten = wal_get_i32(p); p += 4;
            int32_t st = wal_get_i32(p); p += 4;
            int64_t amt = wal_get_i64(p); p += 8;
            uint16_t tlen = wal_get_u16(p); p += 2;
            if ((size_t)(end - p) < tlen) break;
            const char* tag = (const char*)p;
            p += tlen;

            if (!cur || cur->nrows >= chunk_sz) {
                if (cur) adb_seg_compute_meta(cur);
                cur = alloc_seg_with_cap(chunk_sz);
                if (!cur) goto fail_ra;
                if (list->len >= cap) {
                    cap *= 2;
                    adb_segment** ni = (adb_segment**)realloc(list->items, cap * sizeof(adb_segment*));
                    if (!ni) { adb_seg_finalizer(cur); goto fail_ra; }
                    list->items = ni;
                }
                list->items[list->len++] = cur;
            }
            int32_t tc = adb_intern_tag(&cur->tag_dict, &cur->tag_lens, &cur->tag_dict_len, &cur->tag_dict_cap, tag, tlen);
            if (tc < 0) goto fail_ra;
            uint32_t idx = cur->nrows++;
            cur->ids[idx] = id;
            cur->tss[idx] = ts;
            cur->tenants[idx] = ten;
            cur->statuses[idx] = st;
            cur->amounts[idx] = amt;
            cur->tag_codes[idx] = tc;
        }
    }
    if (cur) adb_seg_compute_meta(cur);
    free(pbuf);
    close(fd);
    adb_maybe_trim(1);
    return list;

fail_ra:
    free(pbuf);
    for (size_t k = 0; k < list->len; k++) adb_seg_finalizer(list->items[k]);
    free(list->items);
    free(list);
    close(fd);
    return NULL;
}
