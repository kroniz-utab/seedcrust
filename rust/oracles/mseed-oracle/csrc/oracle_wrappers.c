/* Thin plain-argument C oracle wrappers around read-only EarthScope libmseed 3.1.11. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "libmseed.h"
#include "packdata.h"
#include "unpackdata.h"

uint32_t oracle_crc32c(const uint8_t *input, int length, uint32_t previous) {
    return ms_crc32c(input, length, previous);
}

int oracle_sid2nslc(const char *sid, char *net, size_t netsize, char *sta, size_t stasize,
                    char *loc, size_t locsize, char *chan, size_t chansize) {
    return ms_sid2nslc_n(sid, net, netsize, sta, stasize, loc, locsize, chan, chansize);
}

int oracle_nslc2sid(char *sid, int sidlen, const char *net, const char *sta, const char *loc,
                    const char *chan) {
    return ms_nslc2sid(sid, sidlen, 0, net, sta, loc, chan);
}

int64_t oracle_time2nstime(int year, int yday, int hour, int min, int sec, uint32_t nsec) {
    return ms_time2nstime(year, yday, hour, min, sec, nsec);
}

int oracle_nstime2time(int64_t nstime, uint16_t *year, uint16_t *yday, uint8_t *hour,
                       uint8_t *min, uint8_t *sec, uint32_t *nsec) {
    return ms_nstime2time(nstime, year, yday, hour, min, sec, nsec);
}

int64_t oracle_timestr2nstime(const char *timestr) {
    return ms_timestr2nstime(timestr);
}

int oracle_nstime2timestr(int64_t nstime, char *out, size_t outsize, int timeformat,
                          int subseconds) {
    char *res = ms_nstime2timestr_n(nstime, out, outsize, (ms_timeformat_t)timeformat,
                                    (ms_subseconds_t)subseconds);
    return res ? 0 : -1;
}

int64_t oracle_sampletime(int64_t time, int64_t offset, double samprate) {
    return ms_sampletime(time, offset, samprate);
}

int oracle_readleapsecondfile(const char *path) {
    return ms_readleapsecondfile(path);
}

int64_t oracle_encode_steim1(const int32_t *input, uint64_t samplecount, uint8_t *output,
                             uint64_t outputlen, int32_t diff0, uint32_t *byteswritten,
                             int swapflag) {
    return msr_encode_steim1((int32_t *)input, samplecount, (int32_t *)output, outputlen, diff0,
                             byteswritten, swapflag);
}

int64_t oracle_encode_steim2(const int32_t *input, uint64_t samplecount, uint8_t *output,
                             uint64_t outputlen, int32_t diff0, uint32_t *byteswritten,
                             int swapflag) {
    return msr_encode_steim2((int32_t *)input, samplecount, (int32_t *)output, outputlen, diff0,
                             byteswritten, "ORACLE", swapflag);
}

int64_t oracle_decode_data(const uint8_t *input, uint64_t inputsize, uint8_t encoding,
                           uint64_t samplecount, void *output, uint64_t outputsize,
                           char *sampletype, int8_t swapflag) {
    return ms_decode_data(input, inputsize, encoding, samplecount, output, outputsize, sampletype,
                          swapflag, "ORACLE", 0);
}

int oracle_parse_record(const uint8_t *record, uint64_t recbuflen, uint8_t validate_crc,
                        uint8_t unpack_data, uint8_t *out_formatversion, int32_t *out_reclen,
                        char *out_sid, size_t out_sid_cap, int64_t *out_starttime,
                        double *out_samprate, int16_t *out_encoding, uint8_t *out_pubversion,
                        uint8_t *out_flags, int64_t *out_samplecnt, uint32_t *out_crc,
                        char *out_extra, size_t out_extra_cap, uint16_t *out_extralen,
                        void *out_samples, uint64_t out_samples_cap, char *out_sampletype,
                        int64_t *out_numsamples) {
    MS3Record *msr = NULL;
    uint32_t flags = 0;
    if (validate_crc) flags |= MSF_VALIDATECRC;
    if (unpack_data) flags |= MSF_UNPACKDATA;

    int rc = msr3_parse((const char *)record, recbuflen, &msr, flags, 0);
    if (rc != MS_NOERROR || !msr) {
        if (msr) msr3_free(&msr);
        return rc == MS_NOERROR ? MS_GENERROR : rc;
    }

    if (out_formatversion) *out_formatversion = msr->formatversion;
    if (out_reclen) *out_reclen = msr->reclen;
    if (out_sid && out_sid_cap > 0) {
        strncpy(out_sid, msr->sid, out_sid_cap - 1);
        out_sid[out_sid_cap - 1] = '\0';
    }
    if (out_starttime) *out_starttime = msr->starttime;
    if (out_samprate) *out_samprate = msr->samprate;
    if (out_encoding) *out_encoding = msr->encoding;
    if (out_pubversion) *out_pubversion = msr->pubversion;
    if (out_flags) *out_flags = msr->flags;
    if (out_samplecnt) *out_samplecnt = msr->samplecnt;
    if (out_crc) *out_crc = msr->crc;
    if (out_extralen) *out_extralen = msr->extralength;
    if (out_extra && out_extra_cap > 0) {
        if (msr->extra && msr->extralength > 0) {
            size_t n = msr->extralength < out_extra_cap - 1 ? msr->extralength : out_extra_cap - 1;
            memcpy(out_extra, msr->extra, n);
            out_extra[n] = '\0';
        } else {
            out_extra[0] = '\0';
        }
    }
    if (out_sampletype) *out_sampletype = msr->sampletype;
    if (out_numsamples) *out_numsamples = msr->numsamples;
    if (out_samples && msr->datasamples && msr->numsamples > 0) {
        uint8_t ssize = ms_samplesize(msr->sampletype);
        uint64_t bytes = (uint64_t)msr->numsamples * ssize;
        if (bytes > out_samples_cap) {
            msr3_free(&msr);
            return MS_GENERROR;
        }
        memcpy(out_samples, msr->datasamples, bytes);
    }

    msr3_free(&msr);
    return MS_NOERROR;
}

typedef struct {
    uint8_t *buf;
    size_t cap;
    size_t len;
    int overflow;
} PackBuf;

static void pack_collector(char *record, int reclen, void *handlerdata) {
    PackBuf *pb = (PackBuf *)handlerdata;
    if (pb->len + (size_t)reclen > pb->cap) {
        pb->overflow = 1;
        return;
    }
    memcpy(pb->buf + pb->len, record, (size_t)reclen);
    pb->len += (size_t)reclen;
}

int oracle_pack_record(uint8_t formatversion, int32_t reclen, int16_t encoding, const char *sid,
                       int64_t starttime, double samprate, uint8_t pubversion, uint8_t hdr_flags,
                       const char *extra_json, const void *samples, int64_t numsamples,
                       char sampletype, uint8_t *out_buf, size_t out_cap, size_t *out_len,
                       int64_t *out_packedsamples) {
    MS3Record msr = MS3Record_INITIALIZER;
    msr.formatversion = formatversion;
    msr.reclen = reclen;
    msr.encoding = encoding;
    strncpy(msr.sid, sid, LM_SIDLEN - 1);
    msr.starttime = starttime;
    msr.samprate = samprate;
    msr.pubversion = pubversion;
    msr.flags = hdr_flags;
    msr.samplecnt = numsamples;
    msr.numsamples = numsamples;
    msr.sampletype = sampletype;
    msr.datasamples = (void *)samples;
    if (extra_json && extra_json[0] != '\0') {
        msr.extra = (char *)extra_json;
        msr.extralength = (uint16_t)strlen(extra_json);
    }

    PackBuf pb = {out_buf, out_cap, 0, 0};
    uint32_t flags = MSF_FLUSHDATA;
    if (formatversion == 2) flags |= MSF_PACKVER2;

    int recs = msr3_pack(&msr, pack_collector, &pb, out_packedsamples, flags, 0);
    if (pb.overflow) return -1;
    if (out_len) *out_len = pb.len;
    return recs;
}

int oracle_repack_mseed2(const uint8_t *in_rec, uint64_t in_len, int32_t target_reclen,
                         uint8_t *out_rec, uint32_t out_cap) {
    MS3Record *msr = NULL;
    int rc = msr3_parse((const char *)in_rec, in_len, &msr, MSF_VALIDATECRC, 0);
    if (rc != MS_NOERROR || !msr) {
        if (msr) msr3_free(&msr);
        return -1;
    }
    if (target_reclen > 0) {
        msr->reclen = target_reclen;
    }
    int n = msr3_repack_mseed2(msr, (char *)out_rec, out_cap, 0);
    msr3_free(&msr);
    return n;
}

int oracle_repack_mseed3(const uint8_t *in_rec, uint64_t in_len, uint8_t *out_rec,
                         uint32_t out_cap) {
    MS3Record *msr = NULL;
    int rc = msr3_parse((const char *)in_rec, in_len, &msr, MSF_VALIDATECRC, 0);
    if (rc != MS_NOERROR || !msr) {
        if (msr) msr3_free(&msr);
        return -1;
    }
    int n = msr3_repack_mseed3(msr, (char *)out_rec, out_cap, 0);
    msr3_free(&msr);
    return n;
}
