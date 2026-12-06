// this is the entry point of our application

require("dotenv").config();

const app = require("./app.js");
const PORT = process.env.PORT || 3000;
const connectDB = require("./config/db.js");

async function startServer(){
    await connectDB();

    app.listen(PORT, ()=>{
        console.log(`TaskForge server running on port ${PORT}`);
    })
}

startServer().catch((err) => {
    console.log("server setup failed :", err);
    process.exit(1);
})