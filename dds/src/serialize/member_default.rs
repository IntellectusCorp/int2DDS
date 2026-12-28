//! Value of a member absent from the received sample (DDS-XTypes 1.3 §7.2.2.4.4.4.7, Table 9).

use crate::serialize::core::{SerializationError, SerializationResult};

/// Autoref specialization, called as `(&&&MemberDefault::<T>(PhantomData)).member_default(name)`:
/// `T: Default` first, then an array of `Default` elements (also through a type alias), else
/// [`MemberDefaultFallback`] reports the member as missing.
pub struct MemberDefault<T>(pub core::marker::PhantomData<T>);

pub trait MemberDefaultViaDefault<T> {
    fn member_default(&self, name: &str) -> SerializationResult<T>;
}

impl<T: Default> MemberDefaultViaDefault<T> for &&MemberDefault<T> {
    #[inline]
    fn member_default(&self, _name: &str) -> SerializationResult<T> {
        Ok(T::default())
    }
}

pub trait MemberDefaultViaArray<T> {
    fn member_default(&self, name: &str) -> SerializationResult<T>;
}

impl<E: Default, const N: usize> MemberDefaultViaArray<[E; N]> for &MemberDefault<[E; N]> {
    #[inline]
    fn member_default(&self, _name: &str) -> SerializationResult<[E; N]> {
        Ok(core::array::from_fn(|_| E::default()))
    }
}

pub trait MemberDefaultFallback<T> {
    fn member_default(&self, name: &str) -> SerializationResult<T>;
}

impl<T> MemberDefaultFallback<T> for MemberDefault<T> {
    #[inline]
    fn member_default(&self, name: &str) -> SerializationResult<T> {
        Err(SerializationError::DeserializationError(format!(
            "Missing field `{}`: type has no default value",
            name
        )))
    }
}

/// Array whose elements each take the element's default (Table 9), independent of `[T; N]: Default`.
pub fn member_default_array<T, const N: usize>(
    mut elem: impl FnMut() -> SerializationResult<T>,
) -> SerializationResult<[T; N]> {
    let elems = (0..N).map(|_| elem()).collect::<SerializationResult<Vec<T>>>()?;
    elems.try_into().map_err(|_| {
        SerializationError::DeserializationError("array default length mismatch".to_string())
    })
}
