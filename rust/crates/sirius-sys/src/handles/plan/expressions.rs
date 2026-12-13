use super::{Error, Expression, c_api, factory};

impl Expression {
    /// Create a signed 32-bit literal.
    pub fn literal_int32(value: i32) -> Result<Self, Error> {
        // SAFETY: factory supplies exclusive output slots.
        factory(|out, err| unsafe { c_api::sirius_expression_literal_int32(value, out, err) })
            .map(Self)
    }

    /// Create a finite floating-point literal.
    pub fn literal_float64(value: f64) -> Result<Self, Error> {
        // SAFETY: factory supplies exclusive output slots.
        factory(|out, err| unsafe { c_api::sirius_expression_literal_float64(value, out, err) })
            .map(Self)
    }

    /// Create a calendar date literal in days since 1970-01-01.
    pub fn literal_date32(days: i32) -> Result<Self, Error> {
        // SAFETY: factory supplies exclusive output slots.
        factory(|out, err| unsafe { c_api::sirius_expression_literal_date32(days, out, err) })
            .map(Self)
    }

    /// Copy a UTF-8 string literal.
    pub fn literal_string(text: &str) -> Result<Self, Error> {
        // SAFETY: text stays readable until the factory has copied it.
        factory(|out, err| unsafe {
            c_api::sirius_expression_literal_string(text.as_ptr().cast(), text.len(), out, err)
        })
        .map(Self)
    }

    /// Combine Boolean expressions using a native logical operator.
    pub fn logical(&self, op: u32, right: &Self) -> Result<Self, Error> {
        // SAFETY: both expression handles remain live throughout the call.
        factory(|out, err| unsafe {
            c_api::sirius_expression_logical(self.0.as_ptr(), op, right.0.as_ptr(), out, err)
        })
        .map(Self)
    }

    /// Combine numeric expressions using a native arithmetic operator.
    pub fn arithmetic(&self, op: u32, right: &Self) -> Result<Self, Error> {
        // SAFETY: both expression handles remain live throughout the call.
        factory(|out, err| unsafe {
            c_api::sirius_expression_arithmetic(self.0.as_ptr(), op, right.0.as_ptr(), out, err)
        })
        .map(Self)
    }

    /// Choose between two expressions using this Boolean condition.
    pub fn case_when(&self, then: &Self, otherwise: &Self) -> Result<Self, Error> {
        // SAFETY: all three handles remain live through the call.
        factory(|out, err| unsafe {
            c_api::sirius_expression_case(
                self.0.as_ptr(),
                then.0.as_ptr(),
                otherwise.0.as_ptr(),
                out,
                err,
            )
        })
        .map(Self)
    }
}
