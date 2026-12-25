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

typedef struct adb_segment {
    uint32_t magic;
    uint32_t nrows;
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

    int64_t  checksum;
    int      id_ordered;
    int      ts_ordered;
    int64_t  zm_min[6];
    int64_t  zm_max[6];

    /* Lazy open-addressing PK hash table for non-id-ordered segments */
    uint32_t  pk_cap;
    int64_t*  pk_keys;
    uint32_t* pk_vals; /* 1-based row index; 0 = empty */
} adb_segment;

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
    free(seg->ids);        seg->ids = NULL;
    free(seg->tss);        seg->tss = NULL;
    free(seg->tenants);    seg->tenants = NULL;
    free(seg->statuses);   seg->statuses = NULL;
    free(seg->amounts);    seg->amounts = NULL;
    free(seg->tag_codes);  seg->tag_codes = NULL;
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
}

static size_t adb_seg_bytes(const adb_segment* seg) {
    size_t b = (size_t)seg->nrows * (sizeof(int64_t) * 3 + sizeof(int32_t) * 3);
    for (uint32_t i = ADB_STD_TAG_COUNT; i < seg->tag_dict_len; i++) {
        b += seg->tag_lens[i] + 1;
    }
    return b;
}

static inline uint32_t ts_lower_bound(const int64_t* tss, uint32_t n, int64_t lo) {
    uint32_t l = 0, r = n;
    while (l < r) {
        uint32_t m = l + ((r - l) >> 1);
        if (tss[m] < lo) l = m + 1;
        else r = m;
    }
    return l;
}

static inline uint32_t ts_upper_bound(const int64_t* tss, uint32_t n, int64_t hi) {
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
    aura_v cells[6];
    int32_t tc = seg->tag_codes[i];
    cells[0] = g_host->make_int(seg->ids[i]);
    cells[1] = g_host->make_int(seg->tss[i]);
    cells[2] = g_host->make_int(seg->tenants[i]);
    cells[3] = g_host->make_int(seg->statuses[i]);
    cells[4] = g_host->make_int(seg->amounts[i]);
    cells[5] = g_host->make_string(seg->tag_dict[tc], seg->tag_lens[tc]);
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
        aura_cell* cells = (aura_cell*)malloc(count * 6 * sizeof(aura_cell));
        if (!cells) return fail("adb: oom");
        for (size_t k = 0; k < count; k++) {
            uint32_t i = idxs[k];
            int32_t tc = seg->tag_codes[i];
            aura_cell* r = cells + k * 6;
            r[0].kind = AURA_CELL_INT;    r[0].len = 0; r[0].u.i = seg->ids[i];
            r[1].kind = AURA_CELL_INT;    r[1].len = 0; r[1].u.i = seg->tss[i];
            r[2].kind = AURA_CELL_INT;    r[2].len = 0; r[2].u.i = seg->tenants[i];
            r[3].kind = AURA_CELL_INT;    r[3].len = 0; r[3].u.i = seg->statuses[i];
            r[4].kind = AURA_CELL_INT;    r[4].len = 0; r[4].u.i = seg->amounts[i];
            r[5].kind = AURA_CELL_STRING; r[5].len = (uint32_t)seg->tag_lens[tc]; r[5].u.p = seg->tag_dict[tc];
        }
        aura_v rows = g_host->make_rows_typed(cells, count, 6);
        free(cells);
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
        case COL_ID:     return g_host->make_int(seg->ids[i]);
        case COL_TS:     return g_host->make_int(seg->tss[i]);
        case COL_TENANT: return g_host->make_int(seg->tenants[i]);
        case COL_STATUS: return g_host->make_int(seg->statuses[i]);
        case COL_AMOUNT: return g_host->make_int(seg->amounts[i]);
        case COL_TAG: {
            int32_t tc = seg->tag_codes[i];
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
        case COL_ID:     for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg->ids[i]); break;
        case COL_TS:     for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg->tss[i]); break;
        case COL_TENANT: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg->tenants[i]); break;
        case COL_STATUS: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg->statuses[i]); break;
        case COL_AMOUNT: for (uint32_t i = 0; i < n; i++) items[i] = g_host->make_int(seg->amounts[i]); break;
        case COL_TAG:
            for (uint32_t i = 0; i < n; i++) {
                int32_t tc = seg->tag_codes[i];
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

static int ensure_pk_hash(adb_segment* seg) {
    if (seg->pk_cap > 0) return 0;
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
        int64_t k = seg->ids[i];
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
        uint32_t lo = 0, hi = n;
        const int64_t* ids = seg->ids;
        while (lo < hi) {
            uint32_t mid = lo + ((hi - lo) >> 1);
            int64_t v = ids[mid];
            if (v == target) return g_host->make_int((int64_t)mid);
            if (v < target) lo = mid + 1;
            else hi = mid;
        }
        return g_host->make_int(-1);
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
        case COL_ID:     return seg->ids[i];
        case COL_TS:     return seg->tss[i];
        case COL_TENANT: return seg->tenants[i];
        case COL_STATUS: return seg->statuses[i];
        case COL_AMOUNT: return seg->amounts[i];
        case COL_TAG:    return seg->tag_codes[i];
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
    uint32_t i0 = (col == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, lo) : 0;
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
    uint32_t i1 = (col == COL_TS && seg->ts_ordered) ? ts_upper_bound(seg->tss, n, hi) : n;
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
            const int32_t* tcs = seg->tag_codes;
            for (uint32_t i = 0; i < n; i++) {
                if (tcs[i] == tc) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
            }
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->tenants;
        for (uint32_t i = 0; i < n; i++) {
            if (arr[i] == v) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->statuses;
        for (uint32_t i = 0; i < n; i++) {
            if (arr[i] == v) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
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
        uint32_t i0 = ts_lower_bound(seg->tss, n, lo);
        uint32_t i1 = ts_upper_bound(seg->tss, n, hi);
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
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tens = seg->tenants;
        for (uint32_t i = i0; i < i1; i++) {
            if (tens[i] == tv) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
        }
    } else if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < i1; i++) {
            if (tcs[i] == tv) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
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
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TS && seg->ts_ordered && c2 == COL_AMOUNT) {
        const int64_t* amts = seg->amounts;
        for (uint32_t i = i0; i < i1; i++) {
            if (amts[i] >= v2) { if (ib_push(&ib, i) != 0) { ib_free(&ib); return fail("adb: oom"); } }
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
    uint32_t i0 = (c2 == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, v2) : 0;
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_STATUS && c2 == COL_AMOUNT) {
        int32_t sv = (int32_t)v1;
        const int32_t* sts = seg->statuses;
        const int64_t* amts = seg->amounts;
        for (uint32_t i = i0; i < n; i++) {
            if (sts[i] == sv && amts[i] >= v2) {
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
    uint32_t i0 = (c4 == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, lo4) : 0;
    idx_buf ib; ib_init(&ib);
    if (c1 == COL_TENANT && c2 == COL_STATUS && c3 == COL_TAG && c4 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1, sv = (int32_t)v2, tcv = (int32_t)v3;
        const int32_t* tens = seg->tenants;
        const int32_t* sts = seg->statuses;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < n; i++) {
            if (tens[i] == tv && sts[i] == sv && tcs[i] == tcv) {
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
            const int32_t* tcs = seg->tag_codes;
            for (uint32_t i = 0; i < n; i++) cnt += (tcs[i] == tc);
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->tenants;
        for (uint32_t i = 0; i < n; i++) cnt += (arr[i] == v);
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->statuses;
        for (uint32_t i = 0; i < n; i++) cnt += (arr[i] == v);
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
        uint32_t i0 = ts_lower_bound(seg->tss, n, lo);
        uint32_t i1 = ts_upper_bound(seg->tss, n, hi);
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
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    int64_t cnt = 0;
    if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < i1; i++) cnt += (tcs[i] == tv);
    } else if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tens = seg->tenants;
        for (uint32_t i = i0; i < i1; i++) cnt += (tens[i] == tv);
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
        i0 = ts_lower_bound(seg->tss, n, ts_lo);
        i1 = ts_upper_bound(seg->tss, n, ts_hi);
    }
    int64_t c1 = 0, sum1 = 0, c2 = 0, sum2 = 0;
    const int64_t* tss = seg->tss;
    const int64_t* amts = seg->amounts;
    const int32_t* sts = seg->statuses;
    int32_t st1 = (int32_t)s1, st2 = (int32_t)s2;
    if (seg->ts_ordered) {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t a = amts[i];
            if (a >= amt_lo) {
                int32_t st = sts[i];
                if (st == st1) { c1++; sum1 += a; }
                else if (st == st2) { c2++; sum2 += a; }
            }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = tss[i];
            int64_t a = amts[i];
            if (t >= ts_lo && t <= ts_hi && a >= amt_lo) {
                int32_t st = sts[i];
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
    uint32_t n = seg->nrows;
    if (seg->id_ordered) {
        uint32_t lo = 0, hi = n;
        const int64_t* ids = seg->ids;
        while (lo < hi) {
            uint32_t mid = lo + ((hi - lo) >> 1);
            int64_t v = ids[mid];
            if (v == target) return (int64_t)mid;
            if (v < target) lo = mid + 1;
            else hi = mid;
        }
        return -1;
    }
    if (ensure_pk_hash(seg) != 0) return -1;
    uint32_t mask = seg->pk_cap - 1;
    uint32_t slot = (uint32_t)hash_i64(target) & mask;
    while (seg->pk_vals[slot] != 0) {
        if (seg->pk_keys[slot] == target)
            return (int64_t)(seg->pk_vals[slot] - 1);
        slot = (slot + 1) & mask;
    }
    return -1;
}

int64_t adb_c_seg_col_i64(void* sp, int64_t col, int64_t idx) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || idx < 0 || (uint64_t)idx >= seg->nrows) return 0;
    return col_val_i64(seg, (int)col, (uint32_t)idx);
}

const char* adb_c_seg_row_tag(void* sp, int64_t idx) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC || idx < 0 || (uint64_t)idx >= seg->nrows) return "";
    return seg->tag_dict[seg->tag_codes[(uint32_t)idx]];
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
    uint32_t n = seg->nrows;
    scan_res_reset(n);
    if (col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc >= 0) {
            const int32_t* tcs = seg->tag_codes;
            for (uint32_t i = 0; i < n; i++) {
                if (tcs[i] == tc) { if (scan_res_push(i) != 0) return -1; }
            }
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->tenants;
        for (uint32_t i = 0; i < n; i++) {
            if (arr[i] == v) { if (scan_res_push(i) != 0) return -1; }
        }
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->statuses;
        for (uint32_t i = 0; i < n; i++) {
            if (arr[i] == v) { if (scan_res_push(i) != 0) return -1; }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) == val_int) { if (scan_res_push(i) != 0) return -1; }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_range(void* sp, int64_t col, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = ts_lower_bound(seg->tss, n, lo);
        uint32_t i1 = ts_upper_bound(seg->tss, n, hi);
        scan_res_reset(i1 - i0);
        for (uint32_t i = i0; i < i1; i++) {
            if (scan_res_push(i) != 0) return -1;
        }
        return (int64_t)g_scan_res.count;
    }
    scan_res_reset(n);
    for (uint32_t i = 0; i < n; i++) {
        int64_t v = col_val_i64(seg, (int)col, i);
        if (v >= lo && v <= hi) { if (scan_res_push(i) != 0) return -1; }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_ge(void* sp, int64_t col, int64_t lo) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    uint32_t i0 = (col == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, lo) : 0;
    scan_res_reset(n - i0);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = i0; i < n; i++) { if (scan_res_push(i) != 0) return -1; }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)col, i) >= lo) { if (scan_res_push(i) != 0) return -1; }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_le(void* sp, int64_t col, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    uint32_t i1 = (col == COL_TS && seg->ts_ordered) ? ts_upper_bound(seg->tss, n, hi) : n;
    scan_res_reset(i1);
    if (col == COL_TS && seg->ts_ordered) {
        for (uint32_t i = 0; i < i1; i++) { if (scan_res_push(i) != 0) return -1; }
    } else {
        for (uint32_t i = 0; i < i1; i++) {
            if (col_val_i64(seg, (int)col, i) <= hi) { if (scan_res_push(i) != 0) return -1; }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_eq(void* sp, int64_t c1, int64_t v1, const char* s1,
                                  int64_t c2, int64_t v2, const char* s2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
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
            if (scan_res_push(i) != 0) return -1;
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_range(void* sp, int64_t c1, int64_t v1, const char* s1,
                                     int64_t c2, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(n); return 0; }
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    scan_res_reset(i1 - i0);
    if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tens = seg->tenants;
        for (uint32_t i = i0; i < i1; i++) {
            if (tens[i] == tv) { if (scan_res_push(i) != 0) return -1; }
        }
    } else if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < i1; i++) {
            if (tcs[i] == tv) { if (scan_res_push(i) != 0) return -1; }
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            if (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1) {
                if (scan_res_push(i) != 0) return -1;
            }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_range_ge(void* sp, int64_t c1, int64_t lo, int64_t hi,
                                     int64_t c2, int64_t v2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (c1 == COL_TS && seg->ts_ordered) {
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    scan_res_reset(i1 - i0);
    if (c1 == COL_TS && seg->ts_ordered && c2 == COL_AMOUNT) {
        const int64_t* amts = seg->amounts;
        for (uint32_t i = i0; i < i1; i++) {
            if (amts[i] >= v2) { if (scan_res_push(i) != 0) return -1; }
        }
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x1 = col_val_i64(seg, (int)c1, i);
            if (x1 >= lo && x1 <= hi && col_val_i64(seg, (int)c2, i) >= v2) {
                if (scan_res_push(i) != 0) return -1;
            }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and2_eq_ge(void* sp, int64_t c1, int64_t v1, const char* s1,
                                  int64_t c2, int64_t v2) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { scan_res_reset(n); return 0; }
        v1 = tc;
    }
    uint32_t i0 = (c2 == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, v2) : 0;
    scan_res_reset(n - i0);
    if (c1 == COL_STATUS && c2 == COL_AMOUNT) {
        int32_t sv = (int32_t)v1;
        const int32_t* sts = seg->statuses;
        const int64_t* amts = seg->amounts;
        for (uint32_t i = i0; i < n; i++) {
            if (sts[i] == sv && amts[i] >= v2) { if (scan_res_push(i) != 0) return -1; }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 && col_val_i64(seg, (int)c2, i) >= v2) {
                if (scan_res_push(i) != 0) return -1;
            }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_scan_and4(void* sp, int64_t c1, int64_t v1, int64_t c2, int64_t v2,
                            int64_t c3, const char* s3, int64_t c4, int64_t lo4) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    int64_t v3 = 0;
    if (c3 == COL_TAG) {
        int32_t tc = s3 ? adb_lookup_tag(seg, s3, strlen(s3)) : -1;
        if (tc < 0) { scan_res_reset(n); return 0; }
        v3 = tc;
    } else if (s3) {
        v3 = strtoll(s3, NULL, 10);
    }
    uint32_t i0 = (c4 == COL_TS && seg->ts_ordered) ? ts_lower_bound(seg->tss, n, lo4) : 0;
    scan_res_reset(n - i0);
    if (c1 == COL_TENANT && c2 == COL_STATUS && c3 == COL_TAG && c4 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1, sv = (int32_t)v2, tcv = (int32_t)v3;
        const int32_t* tens = seg->tenants;
        const int32_t* sts = seg->statuses;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < n; i++) {
            if (tens[i] == tv && sts[i] == sv && tcs[i] == tcv) {
                if (scan_res_push(i) != 0) return -1;
            }
        }
    } else {
        for (uint32_t i = i0; i < n; i++) {
            if (col_val_i64(seg, (int)c1, i) == v1 &&
                col_val_i64(seg, (int)c2, i) == v2 &&
                col_val_i64(seg, (int)c3, i) == v3 &&
                col_val_i64(seg, (int)c4, i) >= lo4) {
                if (scan_res_push(i) != 0) return -1;
            }
        }
    }
    return (int64_t)g_scan_res.count;
}

int64_t adb_c_seg_count_eq(void* sp, int64_t col, int64_t val_int, const char* s) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    g_last_scanned = (int64_t)n;
    int64_t cnt = 0;
    if (col == COL_TAG) {
        int32_t tc = s ? adb_lookup_tag(seg, s, strlen(s)) : -1;
        if (tc >= 0) {
            const int32_t* tcs = seg->tag_codes;
            for (uint32_t i = 0; i < n; i++) cnt += (tcs[i] == tc);
        }
    } else if (col == COL_TENANT) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->tenants;
        for (uint32_t i = 0; i < n; i++) cnt += (arr[i] == v);
    } else if (col == COL_STATUS) {
        int32_t v = (int32_t)val_int;
        const int32_t* arr = seg->statuses;
        for (uint32_t i = 0; i < n; i++) cnt += (arr[i] == v);
    } else {
        for (uint32_t i = 0; i < n; i++) cnt += (col_val_i64(seg, (int)col, i) == val_int);
    }
    return cnt;
}

int64_t adb_c_seg_count_range(void* sp, int64_t col, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    if (col == COL_TS && seg->ts_ordered) {
        uint32_t i0 = ts_lower_bound(seg->tss, n, lo);
        uint32_t i1 = ts_upper_bound(seg->tss, n, hi);
        g_last_scanned = (int64_t)(i1 - i0);
        return (int64_t)(i1 - i0);
    }
    g_last_scanned = (int64_t)n;
    int64_t cnt = 0;
    for (uint32_t i = 0; i < n; i++) {
        int64_t v = col_val_i64(seg, (int)col, i);
        cnt += (v >= lo && v <= hi);
    }
    return cnt;
}

int64_t adb_c_seg_count_and2_eq_range(void* sp, int64_t c1, int64_t v1, const char* s1,
                                      int64_t c2, int64_t lo, int64_t hi) {
    adb_segment* seg = (adb_segment*)sp;
    if (!seg || seg->magic != ADB_SEG_MAGIC) return 0;
    uint32_t n = seg->nrows;
    if (c1 == COL_TAG) {
        int32_t tc = s1 ? adb_lookup_tag(seg, s1, strlen(s1)) : -1;
        if (tc < 0) { g_last_scanned = (int64_t)n; return 0; }
        v1 = tc;
    }
    uint32_t i0 = 0, i1 = n;
    if (c2 == COL_TS && seg->ts_ordered) {
        i0 = ts_lower_bound(seg->tss, n, lo);
        i1 = ts_upper_bound(seg->tss, n, hi);
    }
    g_last_scanned = (int64_t)(i1 - i0);
    int64_t cnt = 0;
    if (c1 == COL_TAG && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tcs = seg->tag_codes;
        for (uint32_t i = i0; i < i1; i++) cnt += (tcs[i] == tv);
    } else if (c1 == COL_TENANT && c2 == COL_TS && seg->ts_ordered) {
        int32_t tv = (int32_t)v1;
        const int32_t* tens = seg->tenants;
        for (uint32_t i = i0; i < i1; i++) cnt += (tens[i] == tv);
    } else {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t x2 = col_val_i64(seg, (int)c2, i);
            cnt += (x2 >= lo && x2 <= hi && col_val_i64(seg, (int)c1, i) == v1);
        }
    }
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
    uint32_t n = seg->nrows;
    uint32_t i0 = 0, i1 = n;
    if (seg->ts_ordered) {
        i0 = ts_lower_bound(seg->tss, n, ts_lo);
        i1 = ts_upper_bound(seg->tss, n, ts_hi);
    }
    int64_t c1 = 0, sum1 = 0, c2 = 0, sum2 = 0;
    const int64_t* tss = seg->tss;
    const int64_t* amts = seg->amounts;
    const int32_t* sts = seg->statuses;
    int32_t st1 = (int32_t)s1, st2 = (int32_t)s2;
    if (seg->ts_ordered) {
        for (uint32_t i = i0; i < i1; i++) {
            int64_t a = amts[i];
            if (a >= amt_lo) {
                int32_t st = sts[i];
                if (st == st1) { c1++; sum1 += a; }
                else if (st == st2) { c2++; sum2 += a; }
            }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = tss[i];
            int64_t a = amts[i];
            if (t >= ts_lo && t <= ts_hi && a >= amt_lo) {
                int32_t st = sts[i];
                if (st == st1) { c1++; sum1 += a; }
                else if (st == st2) { c2++; sum2 += a; }
            }
        }
    }
    g_agg_out[0] = c1;
    g_agg_out[1] = sum1;
    g_agg_out[2] = c2;
    g_agg_out[3] = sum2;
    g_agg_out[4] = (int64_t)(i1 - i0);
    return 1;
}

int64_t adb_c_agg_out_at(int64_t k) {
    if (k < 0 || k >= 5) return 0;
    return g_agg_out[k];
}
