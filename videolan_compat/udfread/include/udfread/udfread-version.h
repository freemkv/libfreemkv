/*
 * The version of libudfread whose interface this library has.
 *
 * Part of freemkv, MIT licence.
 */

#ifndef UDFREAD_VERSION_H_
#define UDFREAD_VERSION_H_

#ifdef __cplusplus
extern "C" {
#endif

#define UDFREAD_VERSION_CODE(major, minor, micro) \
    (((major) * 10000) + ((minor) * 100) + (micro))

#define UDFREAD_VERSION_MAJOR  1
#define UDFREAD_VERSION_MINOR  3
#define UDFREAD_VERSION_MICRO  0
#define UDFREAD_VERSION_STRING "1.3.0"

#define UDFREAD_VERSION \
    UDFREAD_VERSION_CODE(UDFREAD_VERSION_MAJOR, UDFREAD_VERSION_MINOR, UDFREAD_VERSION_MICRO)

/* The same of the library in use. Each pointer may be NULL. */
void udfread_get_version(int *major, int *minor, int *micro);

#ifdef __cplusplus
}
#endif

#endif /* UDFREAD_VERSION_H_ */
