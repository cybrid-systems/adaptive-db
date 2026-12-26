/* native/adb_disk_cache.h — On-disk immutable columnar .seg files + bounded LRU column cache.
 * Included by native/adb_ext.c after adb_segment definition and adb_maybe_trim.
 */
#ifndef ADB_DISK_CACHE_H
#define ADB_DISK_CACHE_H

#define ADB_CACHE_MAGIC     0x4144424Bu /* 'ADBK' */
#define ADB_SEG_FILE_MAGIC  0x41444247u /* 'ADBG' */
#define ADB_SEG_FILE_VER    1u
#define ADB_MAN_FILE_MAGIC  0x4144424Du /* 'ADBM' */
#define ADB_MAN_FILE_VER    1u
#define ADB_SEG_HDR_BYTES   184u
#define ADB_SEG_CDIR_BYTES  96u /* 6 * 16 */

static uint32_t g_adb_crc32_tab[256];
static pthread_once_t g_adb_crc32_once = PTHREAD_ONCE_INIT;

static void adb_crc32_init_table(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        g_adb_crc32_tab[i] = c;
    }
}

static uint32_t adb_crc32_buf(const uint8_t* data, size_t len) {
    pthread_once(&g_adb_crc32_once, adb_crc32_init_table);
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++) {
        c = g_adb_crc32_tab[(c ^ data[i]) & 0xFFu] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFu;
}

static inline void adb_put_u32(uint8_t* p, uint32_t v) {
    p[0] = (uint8_t)(v & 0xFFu);
    p[1] = (uint8_t)((v >> 8) & 0xFFu);
    p[2] = (uint8_t)((v >> 16) & 0xFFu);
    p[3] = (uint8_t)((v >> 24) & 0xFFu);
}
static inline void adb_put_u64(uint8_t* p, uint64_t v) {
    adb_put_u32(p, (uint32_t)(v & 0xFFFFFFFFULL));
    adb_put_u32(p + 4, (uint32_t)(v >> 32));
}
static inline void adb_put_i64(uint8_t* p, int64_t v) { adb_put_u64(p, (uint64_t)v); }

static inline uint32_t adb_get_u32(const uint8_t* p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}
static inline uint64_t adb_get_u64(const uint8_t* p) {
    return (uint64_t)adb_get_u32(p) | ((uint64_t)adb_get_u32(p + 4) << 32);
}
static inline int64_t adb_get_i64(const uint8_t* p) { return (int64_t)adb_get_u64(p); }

static int adb_write_all_fd(int fd, const uint8_t* buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, buf + off, len - off);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) return -1;
        off += (size_t)w;
    }
    return 0;
}

static int adb_pread_all_fd(int fd, uint8_t* buf, size_t len, off_t pos) {
    size_t off = 0;
    while (off < len) {
        ssize_t r = pread(fd, buf + off, len - off, pos + (off_t)off);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        off += (size_t)r;
    }
    return 0;
}

static size_t adb_seg_col_bytes(const adb_segment* s, int col) {
    size_t n = (size_t)s->nrows;
    switch (col) {
        case COL_ID:     return (s->id_enc == ADB_ENC_STRIDE1) ? 0 : (s->id_enc == ADB_ENC_DELTA32 ? n * 4 : n * 8);
        case COL_TS:     return (s->ts_enc == ADB_ENC_STRIDE1) ? 0 : (s->ts_enc == ADB_ENC_DELTA32 ? n * 4 : n * 8);
        case COL_TENANT: return (s->ten_enc == ADB_ENC_U16) ? n * 2 : n * 4;
        case COL_STATUS: return (s->st_enc == ADB_ENC_U8) ? n * 1 : n * 4;
        case COL_AMOUNT: return (s->amt_enc == ADB_ENC_U16) ? n * 2 : (s->amt_enc == ADB_ENC_DELTA32 ? n * 4 : n * 8);
        case COL_TAG:    return (s->tag_enc == ADB_ENC_U8) ? n * 1 : n * 4;
        default:         return 0;
    }
}

static const void* adb_seg_col_ptr(const adb_segment* s, int col) {
    switch (col) {
        case COL_ID:     return (s->id_enc == ADB_ENC_STRIDE1) ? NULL : (s->id_enc == ADB_ENC_DELTA32 ? (const void*)s->ids_u32 : (const void*)s->ids);
        case COL_TS:     return (s->ts_enc == ADB_ENC_STRIDE1) ? NULL : (s->ts_enc == ADB_ENC_DELTA32 ? (const void*)s->tss_u32 : (const void*)s->tss);
        case COL_TENANT: return (s->ten_enc == ADB_ENC_U16) ? (const void*)s->tenants_u16 : (const void*)s->tenants;
        case COL_STATUS: return (s->st_enc == ADB_ENC_U8) ? (const void*)s->statuses_u8 : (const void*)s->statuses;
        case COL_AMOUNT: return (s->amt_enc == ADB_ENC_U16) ? (const void*)s->amounts_u16 : (s->amt_enc == ADB_ENC_DELTA32 ? (const void*)s->amounts_u32 : (const void*)s->amounts);
        case COL_TAG:    return (s->tag_enc == ADB_ENC_U8) ? (const void*)s->tags_u8 : (const void*)s->tag_codes;
        default:         return NULL;
    }
}

static void adb_seg_col_set_ptr(adb_segment* s, int col, void* p) {
    switch (col) {
        case COL_ID:
            if (s->id_enc == ADB_ENC_DELTA32) s->ids_u32 = (uint32_t*)p;
            else if (s->id_enc == ADB_ENC_WIDE) s->ids = (int64_t*)p;
            break;
        case COL_TS:
            if (s->ts_enc == ADB_ENC_DELTA32) s->tss_u32 = (uint32_t*)p;
            else if (s->ts_enc == ADB_ENC_WIDE) s->tss = (int64_t*)p;
            break;
        case COL_TENANT:
            if (s->ten_enc == ADB_ENC_U16) s->tenants_u16 = (uint16_t*)p;
            else s->tenants = (int32_t*)p;
            break;
        case COL_STATUS:
            if (s->st_enc == ADB_ENC_U8) s->statuses_u8 = (uint8_t*)p;
            else s->statuses = (int32_t*)p;
            break;
        case COL_AMOUNT:
            if (s->amt_enc == ADB_ENC_U16) s->amounts_u16 = (uint16_t*)p;
            else if (s->amt_enc == ADB_ENC_DELTA32) s->amounts_u32 = (uint32_t*)p;
            else s->amounts = (int64_t*)p;
            break;
        case COL_TAG:
            if (s->tag_enc == ADB_ENC_U8) s->tags_u8 = (uint8_t*)p;
            else s->tag_codes = (int32_t*)p;
            break;
        default:
            break;
    }
}

static void adb_seg_col_free_buf(adb_segment* s, int col) {
    switch (col) {
        case COL_ID:     free(s->ids); s->ids = NULL; free(s->ids_u32); s->ids_u32 = NULL; break;
        case COL_TS:     free(s->tss); s->tss = NULL; free(s->tss_u32); s->tss_u32 = NULL; break;
        case COL_TENANT: free(s->tenants); s->tenants = NULL; free(s->tenants_u16); s->tenants_u16 = NULL; break;
        case COL_STATUS: free(s->statuses); s->statuses = NULL; free(s->statuses_u8); s->statuses_u8 = NULL; break;
        case COL_AMOUNT: free(s->amounts); s->amounts = NULL; free(s->amounts_u16); s->amounts_u16 = NULL; free(s->amounts_u32); s->amounts_u32 = NULL; break;
        case COL_TAG:    free(s->tag_codes); s->tag_codes = NULL; free(s->tags_u8); s->tags_u8 = NULL; break;
        default: break;
    }
}

static adb_col_cache* adb_cache_new(size_t budget_bytes) {
    adb_col_cache* cc = (adb_col_cache*)calloc(1, sizeof(adb_col_cache));
    if (!cc) return NULL;
    cc->magic = ADB_CACHE_MAGIC;
    cc->budget_bytes = budget_bytes;
    pthread_mutex_init(&cc->mu, NULL);
    return cc;
}

static void adb_cache_unlink_locked(adb_col_cache* cc, adb_cache_node* nd) {
    if (!nd->in_lru) return;
    if (nd->prev) nd->prev->next = nd->next;
    else cc->head = nd->next;
    if (nd->next) nd->next->prev = nd->prev;
    else cc->tail = nd->prev;
    nd->prev = NULL;
    nd->next = NULL;
    nd->in_lru = 0;
}

static void adb_cache_push_head_locked(adb_col_cache* cc, adb_cache_node* nd) {
    nd->prev = NULL;
    nd->next = cc->head;
    if (cc->head) cc->head->prev = nd;
    else cc->tail = nd;
    cc->head = nd;
    nd->in_lru = 1;
}

static void adb_cache_evict_locked(adb_col_cache* cc, size_t incoming_bytes) {
    if (cc->budget_bytes == 0) return;
    int evicted_any = 0;
    adb_cache_node* cur = cc->tail;
    while (cur && (cc->used_bytes + incoming_bytes > cc->budget_bytes)) {
        adb_cache_node* prev = cur->prev;
        if (cur->pin_count == 0 && cur->seg && cur->seg->on_disk) {
            adb_segment* s = cur->seg;
            int col = cur->col;
            size_t b = cur->bytes;
            adb_cache_unlink_locked(cc, cur);
            adb_seg_col_free_buf(s, col);
            s->col_resident[col] = 0;
            cur->bytes = 0;
            if (cc->used_bytes >= b) cc->used_bytes -= b;
            else cc->used_bytes = 0;
            cc->evictions++;
            cc->evicted_bytes += b;
            evicted_any = 1;
        }
        cur = prev;
    }
    if (evicted_any) adb_maybe_trim(0);
}

static void adb_cache_detach_seg(adb_segment* seg) {
    if (!seg || !seg->cache) return;
    adb_col_cache* cc = seg->cache;
    pthread_mutex_lock(&cc->mu);
    for (int c = 0; c < 6; c++) {
        adb_cache_node* nd = &seg->cache_nodes[c];
        if (nd->in_lru) {
            adb_cache_unlink_locked(cc, nd);
            if (cc->used_bytes >= nd->bytes) cc->used_bytes -= nd->bytes;
            else cc->used_bytes = 0;
            nd->bytes = 0;
        }
        nd->seg = NULL;
        nd->pin_count = 0;
    }
    pthread_mutex_unlock(&cc->mu);
    seg->cache = NULL;
}

static void adb_cache_register_seg_resident(adb_col_cache* cc, adb_segment* seg) {
    if (!cc || !seg || !seg->on_disk) return;
    seg->cache = cc;
    pthread_mutex_lock(&cc->mu);
    for (int c = 0; c < 6; c++) {
        adb_cache_node* nd = &seg->cache_nodes[c];
        nd->seg = seg;
        nd->col = c;
        if (seg->col_resident[c] && seg->col_len[c] > 0 && !nd->in_lru) {
            nd->bytes = seg->col_len[c];
            adb_cache_push_head_locked(cc, nd);
            cc->used_bytes += nd->bytes;
            if (cc->used_bytes > cc->peak_used_bytes) cc->peak_used_bytes = cc->used_bytes;
        }
    }
    adb_cache_evict_locked(cc, 0);
    pthread_mutex_unlock(&cc->mu);
}

static int adb_seg_load_col_slow(adb_segment* seg, int col) {
    if (!seg || !seg->on_disk || col < 0 || col >= 6) return 0;
    adb_col_cache* cc = seg->cache;
    if (cc) pthread_mutex_lock(&cc->mu);
    if (seg->col_resident[col]) {
        if (cc && seg->cache_nodes[col].in_lru) {
            if (cc->head != &seg->cache_nodes[col]) {
                adb_cache_unlink_locked(cc, &seg->cache_nodes[col]);
                adb_cache_push_head_locked(cc, &seg->cache_nodes[col]);
            }
            cc->hits++;
        }
        if (cc) pthread_mutex_unlock(&cc->mu);
        return 0;
    }
    uint32_t len = seg->col_len[col];
    if (len == 0) {
        seg->col_resident[col] = 1;
        if (cc) {
            cc->hits++;
            pthread_mutex_unlock(&cc->mu);
        }
        return 0;
    }
    if (seg->seg_fd < 0) {
        if (cc) pthread_mutex_unlock(&cc->mu);
        return -1;
    }
    if (cc) adb_cache_evict_locked(cc, (size_t)len);
    uint8_t* buf = (uint8_t*)malloc(len);
    if (!buf) {
        if (cc) pthread_mutex_unlock(&cc->mu);
        return -1;
    }
    if (adb_pread_all_fd(seg->seg_fd, buf, len, (off_t)seg->col_off[col]) != 0) {
        free(buf);
        if (cc) pthread_mutex_unlock(&cc->mu);
        return -1;
    }
    if (adb_crc32_buf(buf, len) != seg->col_crc[col]) {
        free(buf);
        if (cc) pthread_mutex_unlock(&cc->mu);
        return -1;
    }
    adb_seg_col_set_ptr(seg, col, buf);
    seg->col_resident[col] = 1;
    if (cc) {
        adb_cache_node* nd = &seg->cache_nodes[col];
        nd->seg = seg;
        nd->col = col;
        nd->bytes = len;
        if (nd->in_lru) adb_cache_unlink_locked(cc, nd);
        adb_cache_push_head_locked(cc, nd);
        cc->used_bytes += len;
        if (cc->used_bytes > cc->peak_used_bytes) cc->peak_used_bytes = cc->used_bytes;
        cc->misses++;
        cc->pread_ops++;
        cc->pread_bytes += len;
        pthread_mutex_unlock(&cc->mu);
    }
    return 0;
}

static inline int adb_seg_ensure_col(adb_segment* seg, int col) {
    if (!seg || !seg->on_disk) return 0;
    if (__builtin_expect(seg->col_resident[col], 1)) {
        adb_col_cache* cc = seg->cache;
        if (cc && seg->col_len[col] > 0) {
            pthread_mutex_lock(&cc->mu);
            if (seg->col_resident[col]) {
                adb_cache_node* nd = &seg->cache_nodes[col];
                if (nd->in_lru && cc->head != nd) {
                    adb_cache_unlink_locked(cc, nd);
                    adb_cache_push_head_locked(cc, nd);
                }
                cc->hits++;
                pthread_mutex_unlock(&cc->mu);
                return 0;
            }
            pthread_mutex_unlock(&cc->mu);
            return adb_seg_load_col_slow(seg, col);
        }
        return 0;
    }
    return adb_seg_load_col_slow(seg, col);
}

static inline int adb_seg_pin_ensure_mask(adb_segment* seg, uint32_t mask) {
    if (!seg || !seg->on_disk) return 0;
    adb_col_cache* cc = seg->cache;
    if (cc) {
        pthread_mutex_lock(&cc->mu);
        for (int c = 0; c < 6; c++) {
            if (mask & (1u << c)) seg->cache_nodes[c].pin_count++;
        }
        pthread_mutex_unlock(&cc->mu);
    }
    for (int c = 0; c < 6; c++) {
        if (mask & (1u << c)) {
            if (adb_seg_ensure_col(seg, c) != 0) {
                if (cc) {
                    pthread_mutex_lock(&cc->mu);
                    for (int k = 0; k < 6; k++) {
                        if ((mask & (1u << k)) && seg->cache_nodes[k].pin_count > 0)
                            seg->cache_nodes[k].pin_count--;
                    }
                    pthread_mutex_unlock(&cc->mu);
                }
                return -1;
            }
        }
    }
    return 0;
}

static inline void adb_seg_unpin_mask(adb_segment* seg, uint32_t mask) {
    if (!seg || !seg->on_disk || !seg->cache) return;
    adb_col_cache* cc = seg->cache;
    pthread_mutex_lock(&cc->mu);
    for (int c = 0; c < 6; c++) {
        if ((mask & (1u << c)) && seg->cache_nodes[c].pin_count > 0) {
            seg->cache_nodes[c].pin_count--;
        }
    }
    pthread_mutex_unlock(&cc->mu);
}

/* Flush an immutable segment to an atomic on-disk .seg file and bind it to cache */
static int64_t adb_seg_flush_to_disk(adb_segment* seg, adb_col_cache* cc,
                                     const char* seg_path, uint64_t seg_id, int sync_mode) {
    if (!seg || seg->magic != ADB_SEG_MAGIC || !seg_path) return -1;
    size_t plen = strlen(seg_path);
    char* tmp_path = (char*)malloc(plen + 8);
    if (!tmp_path) return -1;
    memcpy(tmp_path, seg_path, plen);
    memcpy(tmp_path + plen, ".tmp", 5);

    int fd = open(tmp_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { free(tmp_path); return -1; }

    /* Compute tag dict section size */
    uint32_t extra_tags = (seg->tag_dict_len > ADB_STD_TAG_COUNT)
                            ? (seg->tag_dict_len - ADB_STD_TAG_COUNT) : 0;
    size_t tag_bytes = 0;
    for (uint32_t i = ADB_STD_TAG_COUNT; i < seg->tag_dict_len; i++) {
        tag_bytes += 4 + seg->tag_lens[i];
    }

    uint64_t cur_off = ADB_SEG_HDR_BYTES + ADB_SEG_CDIR_BYTES + tag_bytes;
    uint64_t col_off[6];
    uint32_t col_len[6];
    uint32_t col_crc[6];
    const void* col_ptrs[6];
    for (int c = 0; c < 6; c++) {
        size_t b = adb_seg_col_bytes(seg, c);
        col_len[c] = (uint32_t)b;
        col_ptrs[c] = adb_seg_col_ptr(seg, c);
        if (b > 0 && col_ptrs[c]) {
            col_off[c] = cur_off;
            col_crc[c] = adb_crc32_buf((const uint8_t*)col_ptrs[c], b);
            cur_off += b;
        } else {
            col_off[c] = 0;
            col_len[c] = 0;
            col_crc[c] = 0;
        }
    }

    uint8_t hbuf[ADB_SEG_HDR_BYTES + ADB_SEG_CDIR_BYTES];
    memset(hbuf, 0, sizeof(hbuf));
    adb_put_u32(hbuf + 0, ADB_SEG_FILE_MAGIC);
    adb_put_u32(hbuf + 4, ADB_SEG_FILE_VER);
    adb_put_u64(hbuf + 8, seg_id);
    adb_put_u32(hbuf + 16, seg->nrows);
    uint32_t flags = (seg->id_ordered ? 1u : 0u) | (seg->ts_ordered ? 2u : 0u);
    adb_put_u32(hbuf + 20, flags);
    adb_put_i64(hbuf + 24, seg->checksum);
    hbuf[32] = seg->id_enc;
    hbuf[33] = seg->ts_enc;
    hbuf[34] = seg->ten_enc;
    hbuf[35] = seg->st_enc;
    hbuf[36] = seg->amt_enc;
    hbuf[37] = seg->tag_enc;
    adb_put_i64(hbuf + 40, seg->id_base);
    adb_put_i64(hbuf + 48, seg->ts_base);
    adb_put_i64(hbuf + 56, seg->amt_base);
    for (int c = 0; c < 6; c++) {
        adb_put_i64(hbuf + 64 + c * 8, seg->zm_min[c]);
        adb_put_i64(hbuf + 112 + c * 8, seg->zm_max[c]);
    }
    adb_put_u32(hbuf + 160, extra_tags);
    /* Column directory at offset 184..279 */
    for (int c = 0; c < 6; c++) {
        uint8_t* cd = hbuf + ADB_SEG_HDR_BYTES + c * 16;
        adb_put_u64(cd + 0, col_off[c]);
        adb_put_u32(cd + 8, col_len[c]);
        adb_put_u32(cd + 12, col_crc[c]);
    }
    /* CRC32 over header[0..179] + cdir[184..279], stored at offset 180 */
    adb_put_u32(hbuf + 180, 0);
    uint32_t hcrc = adb_crc32_buf(hbuf, sizeof(hbuf));
    adb_put_u32(hbuf + 180, hcrc);

    if (adb_write_all_fd(fd, hbuf, sizeof(hbuf)) != 0) goto fail_flush;
    if (extra_tags > 0) {
        uint8_t* tbuf = (uint8_t*)malloc(tag_bytes);
        if (!tbuf) goto fail_flush;
        uint8_t* tp = tbuf;
        for (uint32_t i = ADB_STD_TAG_COUNT; i < seg->tag_dict_len; i++) {
            uint32_t tl = (uint32_t)seg->tag_lens[i];
            adb_put_u32(tp, tl); tp += 4;
            memcpy(tp, seg->tag_dict[i], tl); tp += tl;
        }
        int wrc = adb_write_all_fd(fd, tbuf, tag_bytes);
        free(tbuf);
        if (wrc != 0) goto fail_flush;
    }
    for (int c = 0; c < 6; c++) {
        if (col_len[c] > 0 && col_ptrs[c]) {
            if (adb_write_all_fd(fd, (const uint8_t*)col_ptrs[c], col_len[c]) != 0) goto fail_flush;
        }
    }
    if (sync_mode >= 1) {
        if (fdatasync(fd) != 0) goto fail_flush;
    }
    close(fd);
    fd = -1;
    if (rename(tmp_path, seg_path) != 0) {
        unlink(tmp_path);
        free(tmp_path);
        return -1;
    }
    free(tmp_path);

    int rfd = open(seg_path, O_RDONLY);
    if (rfd < 0) return -1;
    if (seg->seg_fd >= 0) close(seg->seg_fd);
    seg->seg_fd = rfd;
    seg->on_disk = 1;
    seg->disk_seg_id = seg_id;
    for (int c = 0; c < 6; c++) {
        seg->col_off[c] = col_off[c];
        seg->col_len[c] = col_len[c];
        seg->col_crc[c] = col_crc[c];
        seg->col_resident[c] = 1;
    }
    if (cc) {
        pthread_mutex_lock(&cc->mu);
        cc->flush_segs++;
        cc->flush_bytes += cur_off;
        pthread_mutex_unlock(&cc->mu);
        adb_cache_register_seg_resident(cc, seg);
    }
    return (int64_t)cur_off;

fail_flush:
    if (fd >= 0) close(fd);
    unlink(tmp_path);
    free(tmp_path);
    return -1;
}

/* Open an on-disk .seg file lazily: loads ONLY metadata + zone-maps (~400 bytes), zero column data! */
static adb_segment* adb_seg_open_from_disk(const char* seg_path, adb_col_cache* cc) {
    if (!seg_path) return NULL;
    int fd = open(seg_path, O_RDONLY);
    if (fd < 0) return NULL;

    uint8_t hbuf[ADB_SEG_HDR_BYTES + ADB_SEG_CDIR_BYTES];
    if (adb_pread_all_fd(fd, hbuf, sizeof(hbuf), 0) != 0) {
        close(fd);
        return NULL;
    }
    if (adb_get_u32(hbuf + 0) != ADB_SEG_FILE_MAGIC ||
        adb_get_u32(hbuf + 4) != ADB_SEG_FILE_VER) {
        close(fd);
        return NULL;
    }
    uint32_t stored_crc = adb_get_u32(hbuf + 180);
    adb_put_u32(hbuf + 180, 0);
    if (adb_crc32_buf(hbuf, sizeof(hbuf)) != stored_crc) {
        close(fd);
        return NULL;
    }

    adb_segment* seg = (adb_segment*)calloc(1, sizeof(adb_segment));
    if (!seg) { close(fd); return NULL; }
    seg->magic = ADB_SEG_MAGIC;
    seg->seg_fd = fd;
    seg->on_disk = 1;
    seg->disk_seg_id = adb_get_u64(hbuf + 8);
    seg->nrows = adb_get_u32(hbuf + 16);
    seg->cap = seg->nrows;
    uint32_t flags = adb_get_u32(hbuf + 20);
    seg->id_ordered = (flags & 1u) ? 1 : 0;
    seg->ts_ordered = (flags & 2u) ? 1 : 0;
    seg->checksum = adb_get_i64(hbuf + 24);
    seg->id_enc = hbuf[32];
    seg->ts_enc = hbuf[33];
    seg->ten_enc = hbuf[34];
    seg->st_enc = hbuf[35];
    seg->amt_enc = hbuf[36];
    seg->tag_enc = hbuf[37];
    seg->id_base = adb_get_i64(hbuf + 40);
    seg->ts_base = adb_get_i64(hbuf + 48);
    seg->amt_base = adb_get_i64(hbuf + 56);
    for (int c = 0; c < 6; c++) {
        seg->zm_min[c] = adb_get_i64(hbuf + 64 + c * 8);
        seg->zm_max[c] = adb_get_i64(hbuf + 112 + c * 8);
    }
    uint32_t extra_tags = adb_get_u32(hbuf + 160);
    for (int c = 0; c < 6; c++) {
        const uint8_t* cd = hbuf + ADB_SEG_HDR_BYTES + c * 16;
        seg->col_off[c] = adb_get_u64(cd + 0);
        seg->col_len[c] = adb_get_u32(cd + 8);
        seg->col_crc[c] = adb_get_u32(cd + 12);
        seg->col_resident[c] = (seg->col_len[c] == 0) ? 1 : 0;
        seg->cache_nodes[c].seg = seg;
        seg->cache_nodes[c].col = c;
    }

    if (adb_init_tag_dict(&seg->tag_dict, &seg->tag_lens, &seg->tag_dict_len, &seg->tag_dict_cap) != 0) {
        close(fd);
        seg->seg_fd = -1;
        adb_seg_finalizer(seg);
        return NULL;
    }
    if (extra_tags > 0) {
        off_t pos = ADB_SEG_HDR_BYTES + ADB_SEG_CDIR_BYTES;
        for (uint32_t i = 0; i < extra_tags; i++) {
            uint8_t lb[4];
            if (adb_pread_all_fd(fd, lb, 4, pos) != 0) { adb_seg_finalizer(seg); return NULL; }
            pos += 4;
            uint32_t tl = adb_get_u32(lb);
            if (tl > 65536u) { adb_seg_finalizer(seg); return NULL; }
            char* s = (char*)malloc(tl + 1);
            if (!s) { adb_seg_finalizer(seg); return NULL; }
            if (tl > 0 && adb_pread_all_fd(fd, (uint8_t*)s, tl, pos) != 0) {
                free(s); adb_seg_finalizer(seg); return NULL;
            }
            s[tl] = '\0';
            pos += (off_t)tl;
            int32_t code = adb_intern_tag(&seg->tag_dict, &seg->tag_lens, &seg->tag_dict_len, &seg->tag_dict_cap, s, tl);
            free(s);
            if (code < 0) { adb_seg_finalizer(seg); return NULL; }
        }
    }
    seg->cache = cc;
    return seg;
}

#endif /* ADB_DISK_CACHE_H */
