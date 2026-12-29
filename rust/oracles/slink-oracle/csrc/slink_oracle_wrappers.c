#include "globmatch.h"
#include "libslink.h"
#include "slinternal.h"

int
sl_log_r (const SLCD *slconn, int level, int verb, const char *format, ...)
{
  (void)slconn;
  (void)level;
  (void)verb;
  (void)format;
  return 0;
}

int
sl_log_rl (const SLlog *log, int level, int verb, const char *format, ...)
{
  (void)log;
  (void)level;
  (void)verb;
  (void)format;
  return 0;
}

int
oracle_globmatch (const char *string, const char *pattern)
{
  return sl_globmatch (string, pattern);
}

int
oracle_doy2md (int year, int jday, int *month, int *mday)
{
  return sl_doy2md (year, jday, month, mday);
}

int
oracle_isodatetime (char *out, size_t out_cap, const char *datetime)
{
  if (!out || out_cap == 0 || !datetime)
    return -1;
  if (strlen (datetime) + 2 > out_cap)
    return -1;
  return sl_isodatetime (out, datetime) != NULL ? 0 : -1;
}

int
oracle_commadatetime (char *out, size_t out_cap, const char *datetime)
{
  if (!out || out_cap == 0 || !datetime)
    return -1;
  if (strlen (datetime) + 1 > out_cap)
    return -1;
  return sl_commadatetime (out, datetime) != NULL ? 0 : -1;
}

int
oracle_v3to4selector (char *out, int out_cap, const char *selector)
{
  return sl_v3to4selector (out, out_cap, selector) != NULL ? 0 : -1;
}

int
oracle_payload_info (uint8_t format, const char *payload, uint32_t payload_len,
                     char *sourceid, size_t sourceid_size,
                     char *starttimestr, size_t starttimestr_size,
                     double *samplerate, uint32_t *samplecount)
{
  SLpacketinfo info;
  memset (&info, 0, sizeof (info));
  info.payloadformat = (char)format;
  info.payloadlength = payload_len;
  return sl_payload_info (NULL, &info, payload, payload_len, sourceid, sourceid_size,
                          starttimestr, starttimestr_size, samplerate, samplecount);
}
