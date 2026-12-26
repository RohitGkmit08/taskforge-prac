/**
 * Parse and strictly validate a positive integer query parameter.
 * Rejects non-strings (e.g. arrays), decimals, negatives, zero, and non-numeric strings.
 *
 * @param {unknown} rawValue
 * @param {object} options
 * @param {string} options.name Parameter name for error messages
 * @param {number} options.defaultValue Default value when parameter is omitted
 * @param {number} [options.max] Optional inclusive upper bound
 * @returns {{ valid: true, value: number } | { valid: false, message: string }}
 */
function parsePositiveIntParam(rawValue, { name, defaultValue, max }) {
    if (rawValue === undefined) {
        return { valid: true, value: defaultValue };
    }

    if (typeof rawValue !== "string") {
        return {
            valid: false,
            message: `${name} must be a positive integer`
        };
    }

    if (!/^\d+$/.test(rawValue)) {
        return {
            valid: false,
            message: `${name} must be a positive integer`
        };
    }

    const parsed = Number(rawValue);

    if (!Number.isSafeInteger(parsed) || parsed < 1) {
        return {
            valid: false,
            message: `${name} must be a positive integer`
        };
    }

    if (max !== undefined && parsed > max) {
        return {
            valid: false,
            message: `${name} must be between 1 and ${max}`
        };
    }

    return { valid: true, value: parsed };
}

/**
 * Parse and validate standard `page` and `limit` pagination query parameters.
 *
 * @param {object} query Express req.query object
 * @param {object} [options]
 * @param {number} [options.defaultLimit=20]
 * @param {number} [options.maxLimit=100]
 * @returns {{ valid: true, page: number, limit: number } | { valid: false, message: string }}
 */
function parsePaginationQuery(query = {}, { defaultLimit = 20, maxLimit = 100 } = {}) {
    const pageResult = parsePositiveIntParam(query.page, {
        name: "page",
        defaultValue: 1
    });

    if (!pageResult.valid) {
        return pageResult;
    }

    const limitResult = parsePositiveIntParam(query.limit, {
        name: "limit",
        defaultValue: defaultLimit,
        max: maxLimit
    });

    if (!limitResult.valid) {
        return limitResult;
    }

    const skip = (pageResult.value - 1) * limitResult.value;

    if (!Number.isSafeInteger(skip)) {
        return {
            valid: false,
            message: "page is too large"
        };
    }

    return {
        valid: true,
        page: pageResult.value,
        limit: limitResult.value
    };
}

module.exports = {
    parsePositiveIntParam,
    parsePaginationQuery
};
