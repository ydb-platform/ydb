#pragma once

/* Required to get rand_s() from stdlib.h, has to be defined before the first include */
#define _CRT_RAND_S

#include "config-linux.h"

#include <ws2tcpip.h>

#undef HAVE_AUTHDAEMON
#undef HAVE_DIRENT_H
#undef HAVE_DLFCN_H
#undef HAVE_GETTIMEOFDAY
#undef HAVE_JRAND48
#undef HAVE_SASLAUTHD
#undef HAVE_SYSLOG
#undef HAVE_UNISTD_H

#undef HIER_DELIMITER
#define HIER_DELIMITER '\\'

#undef SASL_DB_PATH
#define SASL_DB_PATH "c:\\CMU\\sasldb2"

/* Windows calls these functions something else */
#define strcasecmp stricmp
#define strncasecmp strnicmp

#ifdef _WIN64
typedef __int64 ssize_t;
#else
typedef int ssize_t;
#endif
