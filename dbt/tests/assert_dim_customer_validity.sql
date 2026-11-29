select
    customer_sk,
    source_system,
    source_customer_id,
    valid_from,
    valid_to,
    is_current

from {{ ref('dim_customer') }}

where
    -- Current records must have no end date.
    (is_current = true and valid_to is not null)

    -- Historical records must have an end date.
    or (is_current = false and valid_to is null)

    -- End date must be later than start date.
    or (valid_to is not null and valid_to <= valid_from)

    -- Current records must have a valid start date.
    or valid_from is null

    -- Current flag must not be null.
    or is_current is null