const {validateAndTransformRecord } = require("../../src/validators/csvValidator.js");

// Test 1: Valid record
const validRecord = {
    id: "1",
    name: "Alice Johnson",
    email: "ALICE@example.com",
    age: "25"
};

// Test 2: Missing name
const missingName = {
    id: "2",
    name: "",
    email: "bob@example.com",
    age: "30"
};

// Test 3: Invalid email
const invalidEmail = {
    id: "3",
    name: "Charlie",
    email: "charlieexample.com",
    age: "28"
};

// Test 4: Invalid age
const invalidAge = {
    id: "4",
    name: "David",
    email: "david@example.com",
    age: "abc"
};

console.log("Test 1 - Valid record:");
console.log(validateAndTransformRecord(validRecord));

console.log("\nTest 2 - Missing name:");
console.log(validateAndTransformRecord(missingName));

console.log("\nTest 3 - Invalid email:");
console.log(validateAndTransformRecord(invalidEmail));

console.log("\nTest 4 - Invalid age:");
console.log(validateAndTransformRecord(invalidAge));