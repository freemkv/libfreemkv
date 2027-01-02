/*
 * The version of libaacs whose interface this library has.
 *
 * Part of freemkv, MIT licence.
 */

#ifndef AACS_VERSION_H_
#define AACS_VERSION_H_

#define AACS_VERSION_CODE(major, minor, micro) \
    (((major) * 10000) + ((minor) * 100) + (micro))

#define AACS_VERSION_MAJOR  0
#define AACS_VERSION_MINOR  13
#define AACS_VERSION_MICRO  0
#define AACS_VERSION_STRING "0.13.0"

#define AACS_VERSION \
    AACS_VERSION_CODE(AACS_VERSION_MAJOR, AACS_VERSION_MINOR, AACS_VERSION_MICRO)

#endif /* AACS_VERSION_H_ */
