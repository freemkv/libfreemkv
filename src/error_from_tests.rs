use super::*;
use crate::error::*;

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
