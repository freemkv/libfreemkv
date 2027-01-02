/*
 * The copy control flags of a title, as aacs_get_basic_cci returns them.
 *
 * Part of freemkv, MIT licence.
 */

#ifndef AACS_CCI_DATA_H_
#define AACS_CCI_DATA_H_

#include <stdint.h>

typedef struct aacs_basic_cci {
    uint8_t epn;              /* counts when cci is 0: copies stay protected */
    uint8_t cci;              /* 0 free, 1 no more copies, 2 one copy, 3 none */
    uint8_t image_constraint; /* analogue outputs get a smaller picture */
    uint8_t digital_only;     /* no analogue output */
    uint8_t apstb;            /* copy protection of an analogue output */

    uint16_t num_titles;
    /* A bit for each title, the highest first: 1 when it needs permission
     * from a server. */
    uint8_t title_type[1024 / 8];
} AACS_BASIC_CCI;

#endif /* AACS_CCI_DATA_H_ */
