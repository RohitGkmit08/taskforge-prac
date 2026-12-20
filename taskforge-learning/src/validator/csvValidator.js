/**What this function does - 
It receives one parsed CSV record:
{
    id: "1",
    name: "Alice Johnson",
    email: "ALICE@EXAMPLE.COM",
    age: "25"
}

It performs validation and returns one of two possible results.
if invalid =>  {
    valid: false,
    error: "Invalid email format"
}

if valid => {
    valid: true,
    data: {
        id: "1",
        name: "Alice Johnson",
        email: "alice@example.com",
        age: 25
    }
} 

-> CSV parsing checks the structure of the CSV; 
the validator checks whether the actual record meets our application's requirements.
*/
function validateAndTransformRecord(row) {

    // 1. Validate ID
    if (!row.id || !row.id.trim()) {
        return {
            valid: false,
            error: "ID is required"
        };
    }

    // 2. Validate name
    if (!row.name || !row.name.trim()) {
        return {
            valid: false,
            error: "Name is required"
        };
    }

    // 3. Validate email
    if (!row.email || !row.email.trim()) {
        return {
            valid: false,
            error: "Email is required"
        };
    }

    const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

    if (!emailRegex.test(row.email.trim())) {
        return {
            valid: false,
            error: "Invalid email format"
        };
    }

    // 4. Validate age
    if (!row.age || !row.age.trim()) {
        return {
            valid: false,
            error: "Age is required"
        };
    }

    const age = Number(row.age);

    if (!Number.isInteger(age) || age < 1 || age > 120) {
        return {
            valid: false,
            error: "Age must be an integer between 1 and 120"
        };
    }

    // All validations passed. Return transformed data.
    return {
        valid: true,
        data: {
            id: row.id.trim(),
            name: row.name.trim(),
            email: row.email.trim().toLowerCase(),
            age
        }
    };
}

module.exports = {validateAndTransformRecord};