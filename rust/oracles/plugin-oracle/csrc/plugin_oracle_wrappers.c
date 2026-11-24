#include <stddef.h>
#include <stdint.h>
#include <unistd.h>

#include "plugin.h"
#include "seedutil.h"

size_t oracle_plugin_header_size(void) {
    return sizeof(struct PluginPacketHeader);
}

void oracle_plugin_header_offsets(size_t out[12]) {
    out[0] = offsetof(struct PluginPacketHeader, packtype);
    out[1] = offsetof(struct PluginPacketHeader, station);
    out[2] = offsetof(struct PluginPacketHeader, channel);
    out[3] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, year);
    out[4] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, yday);
    out[5] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, hour);
    out[6] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, minute);
    out[7] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, second);
    out[8] = offsetof(struct PluginPacketHeader, pt) + offsetof(struct ptime, usec);
    out[9] = offsetof(struct PluginPacketHeader, usec_correction);
    out[10] = offsetof(struct PluginPacketHeader, timing_quality);
    out[11] = offsetof(struct PluginPacketHeader, data_size);
}

int oracle_emit_fd63_mseed(int pipe_write_fd, const char *station, const void *dataptr, int packet_size) {
    if (pipe_write_fd != PLUGIN_FD) {
        if (dup2(pipe_write_fd, PLUGIN_FD) < 0) {
            return -1;
        }
    }
    int r = send_mseed(station, dataptr, packet_size);
    if (pipe_write_fd != PLUGIN_FD) {
        close(PLUGIN_FD);
    }
    return r;
}

int oracle_emit_fd63_log(
    int pipe_write_fd,
    const char *station,
    int year,
    int yday,
    int hour,
    int minute,
    int second,
    int usec,
    const char *msg
) {
    if (pipe_write_fd != PLUGIN_FD) {
        if (dup2(pipe_write_fd, PLUGIN_FD) < 0) {
            return -1;
        }
    }
    struct ptime pt;
    pt.year = year;
    pt.yday = yday;
    pt.hour = hour;
    pt.minute = minute;
    pt.second = second;
    pt.usec = usec;
    int r = send_log3(station, &pt, "%s", msg);
    if (pipe_write_fd != PLUGIN_FD) {
        close(PLUGIN_FD);
    }
    return r;
}

int oracle_emit_fd63_raw(
    int pipe_write_fd,
    const char *station,
    const char *channel,
    int year,
    int yday,
    int hour,
    int minute,
    int second,
    int usec,
    int usec_correction,
    int timing_quality,
    const int32_t *dataptr,
    int number_of_samples
) {
    if (pipe_write_fd != PLUGIN_FD) {
        if (dup2(pipe_write_fd, PLUGIN_FD) < 0) {
            return -1;
        }
    }
    struct ptime pt;
    pt.year = year;
    pt.yday = yday;
    pt.hour = hour;
    pt.minute = minute;
    pt.second = second;
    pt.usec = usec;
    int r = send_raw3(station, channel, &pt, usec_correction, timing_quality, dataptr, number_of_samples);
    if (pipe_write_fd != PLUGIN_FD) {
        close(PLUGIN_FD);
    }
    return r;
}

int oracle_seedutil_find_reclen(const char *msrecord, int maxheaderlen) {
    return find_reclen(msrecord, maxheaderlen);
}
