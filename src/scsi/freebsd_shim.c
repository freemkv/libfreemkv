/*
 * FreeBSD SCSI transport: what needs the CAM headers.
 *
 * `union ccb` and `struct cam_device` change between releases, so they are only touched here,
 * compiled against the headers of the system it runs on. `freebsd.rs` decides everything else.
 *
 * A drive is opened through its pass(4) node alone. libcam's cam_open_device() also takes a
 * cd(4) name, but asks /dev/xpt0 for it, a second node the user would have to be let into.
 * XPT_GDEVLIST on the pass node gives the same answer.
 */

#include <sys/types.h>
#include <sys/param.h>
#include <sys/stat.h>
#include <sys/sysctl.h>

#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <cam/cam.h>
#include <cam/cam_ccb.h>
#include <cam/scsi/scsi_all.h>
#include <cam/scsi/scsi_message.h>
#include <camlib.h>

/* `Info` in cam.rs. Text is NUL-terminated unless it fills its field. */
struct shim_info {
	uint64_t	node_device;	/* st_rdev and st_ctim of the node: this attachment */
	int64_t		node_seconds;
	int64_t		node_nanos;
	uint64_t	lun;
	uint64_t	max_phys;	/* kern.maxphys, 0 if unknown */
	uint32_t	max_io;		/* the controller's limit, 0 if it gives none */
	uint32_t	target;
	uint32_t	sim_unit;
	uint32_t	device_type;	/* SCSI peripheral device type */
	char		sim_name[32];
	char		disk[32];	/* the cd(4) instance, "cd0" */
	char		vendor[8];
	char		model[16];
	char		firmware[8];
	char		serial[256];
	char		usb_location[256];
	char		usb_ids[512];
};
_Static_assert(sizeof(struct shim_info) == 1176, "shim_info differs from cam.rs");
_Static_assert(offsetof(struct shim_info, usb_ids) == 664, "shim_info differs from cam.rs");

/* `Reply` in cam.rs. */
struct shim_reply {
	uint32_t	cam_status;	/* with its flag bits */
	int32_t		resid;
	uint8_t		scsi_status;
	uint8_t		sense_size;
	uint8_t		sense_resid;
	uint8_t		sense[32];
};
_Static_assert(sizeof(struct shim_reply) == 44, "shim_reply differs from cam.rs");

/* The values cam.rs knows. */
_Static_assert(CAM_STATUS_MASK == 0x3f && CAM_AUTOSNS_VALID == 0x80, "CAM status flags");
_Static_assert(CAM_REQ_CMP == 0x01 && CAM_REQ_SOFTTIMEOUT == 0x1f, "CAM completed");
_Static_assert(CAM_SCSI_STATUS_ERROR == 0x0c, "CAM SCSI status");
_Static_assert(CAM_BUSY == 0x05 && CAM_REQUEUE_REQ == 0x1b && CAM_RESRC_UNAVAIL == 0x34 &&
    CAM_SCSI_BUSY == 0x3f, "CAM busy");
_Static_assert(CAM_CMD_TIMEOUT == 0x0b && CAM_DEV_NOT_THERE == 0x08 &&
    CAM_SEL_TIMEOUT == 0x0a && CAM_SCSI_BUS_RESET == 0x0e && CAM_AUTOSENSE_FAIL == 0x10 &&
    CAM_DATA_RUN_ERR == 0x12 && CAM_BDR_SENT == 0x17, "CAM failures");
_Static_assert(DFLTPHYS == 65536, "DFLTPHYS");

enum { SHIM_NONE = 0, SHIM_FROM_DEVICE = 1, SHIM_TO_DEVICE = 2 };

static int
ccb_ok(struct cam_device *dev, union ccb *ccb)
{
	return (cam_send_ccb(dev, ccb) == 0 &&
	    (ccb->ccb_h.status & CAM_STATUS_MASK) == CAM_REQ_CMP);
}

/* The name of the cd(4) instance on the same device, from its list of peripherals. */
static void
read_disk_name(struct cam_device *dev, union ccb *ccb, struct shim_info *info)
{
	struct ccb_getdevlist *list = &ccb->cgdl;
	int step;

	CCB_CLEAR_ALL_EXCEPT_HDR(list);
	ccb->ccb_h.func_code = XPT_GDEVLIST;
	/* Bounded: the list starts again whenever it changes meanwhile. */
	for (step = 0; step < 64 && ccb_ok(dev, ccb); step++) {
		if (list->status == CAM_GDEVLIST_LIST_CHANGED) {
			list->index = 0;
			continue;
		}
		if (list->status == CAM_GDEVLIST_ERROR)
			return;
		if (strncmp(list->periph_name, "cd", sizeof(list->periph_name)) == 0) {
			snprintf(info->disk, sizeof(info->disk), "cd%u", list->unit_number);
			return;
		}
		if (list->status == CAM_GDEVLIST_LAST_DEVICE)
			return;
	}
}

static void
read_usb(unsigned int unit, const char *what, char *out, size_t size)
{
	char name[64];
	size_t len = size - 1;

	snprintf(name, sizeof(name), "dev.umass.%u.%%%s", unit, what);
	if (sysctlbyname(name, out, &len, NULL, 0) != 0)
		out[0] = '\0';
}

static void
read_info(struct cam_device *dev, struct shim_info *info)
{
	struct stat st;
	unsigned long max_phys = 0;
	size_t len = sizeof(max_phys);
	union ccb *ccb;

	memset(info, 0, sizeof(*info));
	if (fstat(dev->fd, &st) == 0) {
		info->node_device = (uint64_t)st.st_rdev;
		info->node_seconds = (int64_t)st.st_ctim.tv_sec;
		info->node_nanos = (int64_t)st.st_ctim.tv_nsec;
	}
	info->target = (uint32_t)dev->target_id;
	info->lun = (uint64_t)dev->target_lun;
	info->device_type = dev->pd_type;
	info->sim_unit = dev->sim_unit_number;
	strlcpy(info->sim_name, dev->sim_name, sizeof(info->sim_name));
	memcpy(info->vendor, dev->inq_data.vendor, MIN(sizeof(info->vendor), SID_VENDOR_SIZE));
	memcpy(info->model, dev->inq_data.product, MIN(sizeof(info->model), SID_PRODUCT_SIZE));
	memcpy(info->firmware, dev->inq_data.revision,
	    MIN(sizeof(info->firmware), SID_REVISION_SIZE));
	memcpy(info->serial, dev->serial_num, MIN(sizeof(dev->serial_num), dev->serial_num_len));
	if (sysctlbyname("kern.maxphys", &max_phys, &len, NULL, 0) == 0)
		info->max_phys = max_phys;
	/* A USB drive's controller is named after its umass(4) instance. */
	if (strcmp(dev->sim_name, "umass-sim") == 0) {
		read_usb(dev->sim_unit_number, "location", info->usb_location,
		    sizeof(info->usb_location));
		read_usb(dev->sim_unit_number, "pnpinfo", info->usb_ids, sizeof(info->usb_ids));
	}

	ccb = cam_getccb(dev);
	if (ccb == NULL)
		return;
	ccb->ccb_h.func_code = XPT_PATH_INQ;
	if (ccb_ok(dev, ccb))
		info->max_io = ccb->cpi.maxio;
	read_disk_name(dev, ccb, info);
	cam_freeccb(ccb);
}

/*
 * Open the pass(4) node `node` and describe its device from what the kernel already knows; the
 * drive gets no command. 0, or the errno.
 */
int
freemkv_cam_open(const char *node, struct cam_device **out, struct shim_info *info)
{
	struct cam_device *dev;
	int fd, error;

	/* libcam reports a failure as English text only, so the errno comes from an open of ours. */
	fd = open(node, O_RDWR | O_CLOEXEC);
	if (fd < 0)
		return (errno);
	errno = 0;
	dev = cam_open_pass(node, O_RDWR | O_CLOEXEC, NULL);
	error = errno;
	close(fd);
	if (dev == NULL)
		return (error != 0 ? error : ENXIO);
	read_info(dev, info);
	*out = dev;
	return (0);
}

void
freemkv_cam_close(struct cam_device *dev)
{
	cam_close_device(dev);
}

/*
 * Send one command and wait for it. 0 when the kernel took it, and `reply` says how it ended;
 * else the errno. The kernel repeats nothing and sends no command of its own after a failure.
 */
int
freemkv_cam_execute(struct cam_device *dev, const uint8_t *cdb, uint8_t cdb_len, int direction,
    uint8_t *data, uint32_t data_len, uint32_t timeout_ms, struct shim_reply *reply)
{
	union ccb *ccb;
	uint32_t flags;
	int error = 0;

	memset(reply, 0, sizeof(*reply));
	if (cdb_len > IOCDBLEN)
		return (EINVAL);
	switch (direction) {
	case SHIM_FROM_DEVICE:
		flags = CAM_DIR_IN;
		break;
	case SHIM_TO_DEVICE:
		flags = CAM_DIR_OUT;
		break;
	default:
		flags = CAM_DIR_NONE;
		break;
	}
	if (data_len == 0) {
		flags = CAM_DIR_NONE;
		data = NULL;
	}

	ccb = cam_getccb(dev);
	if (ccb == NULL)
		return (ENOMEM);
	/* A failure must not leave the device queue frozen for the next command. */
	cam_fill_csio(&ccb->csio, 0, NULL, flags | CAM_DEV_QFRZDIS, MSG_SIMPLE_Q_TAG, data,
	    data_len, SSD_FULL_SIZE, cdb_len, timeout_ms);
	memcpy(ccb->csio.cdb_io.cdb_bytes, cdb, cdb_len);

	if (cam_send_ccb(dev, ccb) != 0) {
		error = errno != 0 ? errno : EIO;
	} else {
		reply->cam_status = ccb->ccb_h.status;
		reply->resid = (int32_t)ccb->csio.resid;
		reply->scsi_status = ccb->csio.scsi_status;
		reply->sense_size = ccb->csio.sense_len;
		reply->sense_resid = ccb->csio.sense_resid;
		memcpy(reply->sense, &ccb->csio.sense_data,
		    MIN(sizeof(reply->sense), sizeof(ccb->csio.sense_data)));
	}
	cam_freeccb(ccb);
	return (error);
}
