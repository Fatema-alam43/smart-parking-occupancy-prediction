// Minimal Node-RED settings for the Smart Parking pipeline.
module.exports = {
    flowFile: "flows.json",
    flowFilePretty: true,
    uiPort: process.env.PORT || 1880,
    // Lets the "Kafka consumer" function node load the kafkajs npm package.
    functionExternalModules: true,
    functionTimeout: 0,
    logging: { console: { level: "info", metrics: false, audit: false } },
    editorTheme: { projects: { enabled: false } }
};
