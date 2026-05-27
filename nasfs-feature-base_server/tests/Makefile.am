check_PROGRAMS = test_cache

test_cache_SOURCES = test_cache.c
test_cache_CFLAGS = -Wall -Wextra -pedantic -std=c11 \
    -I$(top_srcdir)/server/include
test_cache_LDFLAGS = -lpthread
test_cache_LDADD =

# We compile the required server sources directly into the test binary,
# since they are not built as a library.
test_cache_SOURCES += \
    $(top_srcdir)/server/src/storage/cache.c \
    $(top_srcdir)/server/src/logging/log.c

TESTS = test_cache
