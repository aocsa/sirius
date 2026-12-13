use super::{Expression, PlanError, ffi, native};

impl Expression {
    /// Construct a non-null, unscoped signed 32-bit literal.
    pub fn literal_int32(value: i32) -> Result<Self, PlanError> {
        Ok(Self(native::Expression::literal_int32(value)?))
    }

    /// Construct a non-null, unscoped Float64 literal. NaN and infinities are rejected.
    pub fn literal_float64(value: f64) -> Result<Self, PlanError> {
        Ok(Self(native::Expression::literal_float64(value)?))
    }

    /// Construct a non-null date literal from the signed number of days since 1970-01-01.
    pub fn literal_date32(days: i32) -> Result<Self, PlanError> {
        Ok(Self(native::Expression::literal_date32(days)?))
    }

    /// Copy a UTF-8 string literal. Empty strings are valid; embedded NULs are not.
    pub fn literal_string(text: &str) -> Result<Self, PlanError> {
        Ok(Self(native::Expression::literal_string(text)?))
    }

    /// SQL three-valued AND. Both operands must be Boolean and have compatible scopes.
    pub fn and(&self, right: &Self) -> Result<Self, PlanError> {
        Ok(Self(self.0.logical(ffi::SIRIUS_LOGICAL_AND, &right.0)?))
    }

    /// SQL three-valued OR. Both operands must be Boolean and have compatible scopes.
    pub fn or(&self, right: &Self) -> Result<Self, PlanError> {
        Ok(Self(self.0.logical(ffi::SIRIUS_LOGICAL_OR, &right.0)?))
    }

    /// Add two Int64 or two Float64 expressions of compatible scopes, without coercion.
    pub fn add(&self, right: &Self) -> Result<Self, PlanError> {
        Ok(Self(
            self.0.arithmetic(ffi::SIRIUS_ARITHMETIC_ADD, &right.0)?,
        ))
    }

    /// Subtract `right` from this expression. The same rules as [`Self::add`] apply.
    pub fn sub(&self, right: &Self) -> Result<Self, PlanError> {
        Ok(Self(
            self.0
                .arithmetic(ffi::SIRIUS_ARITHMETIC_SUBTRACT, &right.0)?,
        ))
    }

    /// Multiply this expression by `right`. The same rules as [`Self::add`] apply.
    pub fn mul(&self, right: &Self) -> Result<Self, PlanError> {
        Ok(Self(
            self.0
                .arithmetic(ffi::SIRIUS_ARITHMETIC_MULTIPLY, &right.0)?,
        ))
    }

    /// Choose `then` when this Boolean expression is TRUE, `otherwise` for FALSE or NULL.
    /// The choices must have one type and all three scopes must be compatible.
    pub fn case_when(&self, then: &Self, otherwise: &Self) -> Result<Self, PlanError> {
        Ok(Self(self.0.case_when(&then.0, &otherwise.0)?))
    }
}
