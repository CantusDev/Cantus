use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Represents a field in v4 JSON payloads that can be omitted,
/// present with `null` (when `T` is `Option<U>`), or present with a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Omissible<T> {
    #[default]
    Omitted,
    Present(T),
}

impl<T> Omissible<T> {
    pub const fn is_omitted(&self) -> bool {
        matches!(self, Self::Omitted)
    }

    pub const fn is_present(&self) -> bool {
        matches!(self, Self::Present(_))
    }

    pub const fn as_ref(&self) -> Omissible<&T> {
        match self {
            Self::Omitted => Omissible::Omitted,
            Self::Present(v) => Omissible::Present(v),
        }
    }

    pub fn map<U, F: FnOnce(T) -> U>(self, f: F) -> Omissible<U> {
        match self {
            Self::Omitted => Omissible::Omitted,
            Self::Present(v) => Omissible::Present(f(v)),
        }
    }

    pub fn into_option(self) -> Option<T> {
        match self {
            Self::Omitted => None,
            Self::Present(v) => Some(v),
        }
    }

    pub fn take_if_present<F: FnOnce(&T) -> bool>(self, predicate: F) -> Option<T> {
        match self {
            Self::Present(v) if predicate(&v) => Some(v),
            _ => None,
        }
    }
}

impl<T> From<T> for Omissible<T> {
    fn from(value: T) -> Self {
        Self::Present(value)
    }
}

impl<T: Serialize> Serialize for Omissible<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Omitted => Err(serde::ser::Error::custom(
                "Omissible::Omitted cannot be serialized directly; use skip_serializing_if = \"Omissible::is_omitted\"",
            )),
            Self::Present(value) => value.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Omissible<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::Present)
    }
}
