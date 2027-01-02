use crate::error::*;

#[test]
fn an_error_of_drive_keeps_the_code_it_always_had() {
    use ::drive::Error as D;
    let path = || "/dev/sg4".to_string();
    for (error, code) in [
        (D::DeviceNotFound { path: path() }, E_DEVICE_NOT_FOUND),
        (D::DevicePermission { path: path() }, E_DEVICE_PERMISSION),
        (
            D::DeviceLocked {
                path: path(),
                kr: 1,
            },
            E_DEVICE_LOCKED,
        ),
        (D::DeviceNotReady { path: path() }, E_DEVICE_NOT_READY),
        (
            D::IoKitPluginFailed {
                path: path(),
                kr: 1,
            },
            E_IOKIT_PLUGIN_FAILED,
        ),
        (
            D::UnsupportedPlatform { target: path() },
            E_UNSUPPORTED_PLATFORM,
        ),
        (D::DriveInquiryShort, E_DRIVE_INQUIRY_SHORT),
        (
            D::InvalidCdbLength { len: 20, max: 16 },
            E_INVALID_CDB_LENGTH,
        ),
        (D::transport(0x28), E_SCSI_ERROR),
        (D::unread(7u32), E_DISC_READ),
        (D::DiscCapacityMalformed, E_DISC_CAPACITY_MALFORMED),
        (D::DiscCapacityOverflow, E_DISC_CAPACITY_OVERFLOW),
        (D::from(std::io::Error::other("bus")), E_IO_ERROR),
        (D::Halted, E_HALTED),
    ] {
        let text = format!("{error:?}");
        let facts = ::drive::extract_scsi_context(&error);
        let here = Error::from(error);
        assert_eq!(here.code(), code, "{text}");
        assert_eq!(crate::extract_scsi_context(&here), facts, "{text}");
    }
}

// Callers and logs go by the code, and a typed error of this crate must come back unchanged.
#[test]
fn an_error_of_udf_keeps_the_code_it_always_had() {
    use udf::Error as U;
    let path = || "/F".to_string();
    for (error, code) in [
        (U::NotUdf, E_UDF_NOT_FILESYSTEM),
        (U::NotFound { path: path() }, E_UDF_NOT_FOUND),
        (U::TooManyDescriptors, E_UDF_AD_CHAIN_TOO_LONG),
        (U::EmbeddedData, E_UDF_EMBEDDED_DATA),
        (U::Unrecorded { path: path() }, E_UDF_UNRECORDED_EXTENT),
        (U::NameCollision { path: path() }, E_DIR_NAME_COLLISION),
        (U::Damaged { lba: 7 }, E_DISC_READ),
        (U::IsoTooLarge { path: path() }, E_ISO_TOO_LARGE),
        (
            U::ImageEndsBeforeRead {
                lba: 7,
                have: 1,
                want: 2,
            },
            E_IMAGE_ENDS_BEFORE_READ,
        ),
        (U::DirImageUnsupportedTree, E_DIR_IMAGE_UNSUPPORTED_TREE),
        (U::DirImageSsifUnsupported, E_DIR_IMAGE_SSIF_UNSUPPORTED),
        (U::DirImagePlacement { path: path() }, E_DIR_IMAGE_PLACEMENT),
        (U::DirImageFanout { path: path() }, E_DIR_IMAGE_FANOUT),
        (U::DirImageTooLarge, E_DIR_IMAGE_TOO_LARGE),
        (U::DirNameTooLong { path: path() }, E_DIR_NAME_TOO_LONG),
        (
            U::DirImageFileChanged { path: path() },
            E_DIR_IMAGE_FILE_CHANGED,
        ),
        (U::Read(Error::Halted.into()), E_HALTED),
        (U::Read(std::io::Error::other("bus")), E_IO_ERROR),
    ] {
        let text = format!("{error:?}");
        assert_eq!(Error::from(error).code(), code, "{text}");
    }
    assert!(matches!(
        Error::from(U::Damaged { lba: 7 }),
        Error::DiscRead {
            sector: 7,
            status: None,
            sense: None
        }
    ));
    assert!(
        matches!(Error::from(U::NotFound { path: path() }), Error::UdfNotFound { path } if path == "/F")
    );
    assert!(
        matches!(Error::from(U::NameCollision { path: path() }), Error::DirNameCollision { host } if host == "/F")
    );
}

#[test]
fn an_error_of_titles_keeps_the_code_it_always_had() {
    use titles::Error as T;
    let stopped = udf::Error::Read(Error::Halted.into());
    for (error, code) in [
        (T::Ifo, E_IFO_PARSE),
        (T::Mpls, E_MPLS_PARSE),
        (T::Clpi, E_CLPI_PARSE),
        (T::Udf(udf::Error::NotUdf), E_UDF_NOT_FILESYSTEM),
        (T::Udf(stopped), E_HALTED),
    ] {
        let text = format!("{error:?}");
        assert_eq!(Error::from(error).code(), code, "{text}");
    }
}

#[test]
fn an_error_of_css_keeps_the_code_it_always_had() {
    use ::css::Error as C;
    let read = |e: Error| C::Udf(udf::Error::Read(e.into()));
    for (error, code) in [
        (C::NoKey, E_WHOLE_DISC_KEY_MISSING),
        (C::Stopped, E_HALTED),
        (C::Udf(udf::Error::Damaged { lba: 7 }), E_DISC_READ),
        (read(Error::Halted), E_HALTED),
        (read(Error::SourceTerminated), E_SOURCE_TERMINATED),
    ] {
        let text = format!("{error:?}");
        assert_eq!(Error::from(error).code(), code, "{text}");
    }
}

#[test]
fn an_error_of_a_format_keeps_the_code_it_always_had() {
    use packetizer::Error as P;
    for (error, code) in [
        (P::Closed, E_STREAM_CLOSED),
        (P::NothingWritten, E_SINK_WROTE_NOTHING),
        (
            P::MostDropped {
                dropped: 3,
                written: 2,
            },
            E_SEAM_PLAN_DROPPED_MOST,
        ),
    ] {
        let io = crate::error_from::of_format(error.into());
        assert_eq!(error_code(&io), Some(code));
        assert_eq!(Error::from(io).code(), code);
    }
    use mp4::Error as M;
    for (error, code) in [
        (M::Invalid, E_MP4_INVALID),
        (M::NoVideoTrack, E_MP4_NO_VIDEO_TRACK),
        (M::MissingCodecPrivate, E_MP4_MISSING_CODEC_PRIVATE),
        (M::UnknownResolution, E_MP4_UNKNOWN_RESOLUTION),
        (M::Empty, E_MUX_EMPTY),
    ] {
        let io = crate::error_from::of_format(error.into());
        assert_eq!(error_code(&io), Some(code));
    }
    use mpeg::Error as S;
    let range = S::TrackRange {
        track: 5,
        tracks: 1,
    };
    for (error, code) in [
        (range, E_MUX_TRACK_RANGE),
        (S::Empty, E_MUX_EMPTY),
        (S::NoVideoTrack, E_MPG_NO_VIDEO_TRACK),
        (S::Unpacketized, E_MPG_UNPACKETIZED),
    ] {
        let io = crate::error_from::of_format(error.into());
        assert_eq!(error_code(&io), Some(code));
    }
    use mkv::Error as K;
    let range = K::TrackRange {
        track: 5,
        tracks: 1,
    };
    for (error, code) in [
        (K::Invalid, E_MKV_SOURCE_INVALID),
        (K::Lacing, E_MKV_LACING_INVALID),
        (K::Unencodable, E_MKV_UNENCODABLE),
        (K::Empty, E_MKV_INVALID),
        (range, E_MUX_TRACK_RANGE),
        (K::HeaderWritten, E_STREAM_HEADER_WRITTEN),
        (K::ReadOnly, E_STREAM_READ_ONLY),
        (K::WriteOnly, E_STREAM_WRITE_ONLY),
    ] {
        let io = crate::error_from::of_format(error.into());
        assert_eq!(error_code(&io), Some(code));
        // Only a title without a frame is a stub that an all-titles rip skips.
        assert_eq!(is_skippable_title_stub(&io), error == K::Empty);
    }
    let other = crate::error_from::of_format(std::io::ErrorKind::StorageFull.into());
    assert_eq!(other.kind(), std::io::ErrorKind::StorageFull);
}
