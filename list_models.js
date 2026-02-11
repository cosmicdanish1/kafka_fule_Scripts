const https = require('https');

const options = {
    hostname: 'generativelanguage.googleapis.com',
    path: `/v1beta/models?key=AIzaSyCEgpxy_KHG9bNoSda4Lpzv3iyFQPuv6oc`,
    method: 'GET'
};

const req = https.request(options, (res) => {
    let body = '';
    res.on('data', (d) => body += d);
    res.on('end', () => {
        console.log(`STATUS: ${res.statusCode}\n`);
        if (res.statusCode === 200) {
            const data = JSON.parse(body);
            console.log('Available models:');
            data.models.forEach(m => {
                console.log(`  - ${m.name} (Supports: ${m.supportedGenerationMethods?.join(', ')})`);
            });
        } else {
            console.log(`ERROR: ${body}`);
        }
    });
});

req.on('error', (e) => console.error(`ERROR: ${e.message}`));
req.end();
