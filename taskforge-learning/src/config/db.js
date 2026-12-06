const mongoose = require("mongoose");

async function connectDB() {
    try{
        const mongoURI = process.env.MONGO_URI

        if(!mongoURI){
            throw new Error("MONGO_URI is not defined")
        }
        await mongoose.connect(mongoURI);

        console.log("mongodb connected")
    }catch(err){
        console.error("MongoDB connection failed:", err.message);
        process.exit(1);
    }
}

module.exports = connectDB;