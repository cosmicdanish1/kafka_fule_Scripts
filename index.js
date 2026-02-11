const fs = require('fs');
const path = require('path');
const clear = require('clear');
const figlet = require('figlet');
const chalk = require('chalk');
const inquirer = require('inquirer');
const tinygradient = require('tinygradient');
const { Client } = require('ssh2');

/**
 * Kafka Polling Analyser
 * Developed by: Md Danish Qureshi
 */

// --- 📂 Folder Initialization ---
function ensureFoldersExist() {
    const folders = ['logs', 'input_vins'];
    folders.forEach(folder => {
        const fullPath = path.join(process.cwd(), folder);
        if (!fs.existsSync(fullPath)) {
            fs.mkdirSync(fullPath, { recursive: true });
        }
    });
}

// Initial Call
ensureFoldersExist();

async function displayBanner() {
    clear();
    const title = figlet.textSync('KAFKA ANALYSER', { horizontalLayout: 'full' });
    console.log(chalk.bold.blue(title));
    console.log(chalk.cyan('='.repeat(60)));
    console.log(chalk.bold.yellow('      Developed by: ') + chalk.bold.green('Md Danish Qureshi'));
    console.log(chalk.cyan('='.repeat(60)));
    console.log('');
}

async function handleLocalFile() {
    console.log(chalk.blue('\n[System] Checking logs directory...'));
    const logsDir = path.join(process.cwd(), 'logs');

    if (!fs.existsSync(logsDir)) {
        fs.mkdirSync(logsDir);
        console.log(chalk.red('No logs folder found. One has been created.'));
        await pause();
        return;
    }

    const files = fs.readdirSync(logsDir).filter(f => f.endsWith('.log'));

    if (files.length === 0) {
        console.log(chalk.red('\nNo .log files found in the logs directory.'));
        await pause();
        return;
    }

    const { selectedLog } = await inquirer.prompt([
        {
            type: 'list',
            name: 'selectedLog',
            message: 'Select a log file to analyze:',
            choices: files
        }
    ]);

    await analyzeLogFile(path.join(logsDir, selectedLog));
}

async function handleServerDownload(isDirectDownload = false, selectedEnvironment = 'hertz') {
    console.log(chalk.magenta('\n[SSH] Initializing connection chain...'));

    const executeCommand = (conn, cmd) => new Promise((res, rej) => {
        conn.exec(cmd, (err, stream) => {
            if (err) return rej(err);
            let stdout = '', stderr = '';
            stream.on('data', d => stdout += d.toString());
            stream.stderr.on('data', d => stderr += d.toString());
            stream.on('close', () => res({ stdout, stderr }));
        });
    });

    const bastionConfig = {
        host: '52.89.10.241',
        port: 22,
        username: 'ec2-user',
        privateKey: fs.readFileSync(path.join(process.cwd(), 'ncc-prod-key.pem'))
    };

    const internalConfig = {
        host: '10.1.1.244',
        port: 22,
        username: 'ubuntu'
    };

    const bastionConn = new Client();

    try {
        await new Promise((resolve, reject) => {
            console.log(chalk.gray(`Connecting to Bastion: ${bastionConfig.host}...`));

            bastionConn.on('ready', () => {
                console.log(chalk.green('✔ Connected to Bastion.'));

                console.log(chalk.gray('Reading internal key from Bastion...'));
                bastionConn.exec('cat /home/ec2-user/ncc-prod-services.pem', (err, stream) => {
                    if (err) return reject(err);
                    let internalKey = '';
                    stream.on('data', d => internalKey += d.toString());
                    stream.on('close', () => {
                        if (!internalKey.trim()) {
                            return reject(new Error('Internal key is empty or inaccessible on Bastion.'));
                        }

                        console.log(chalk.yellow(`Hopping to Kafka Node: ${internalConfig.host}...`));
                        bastionConn.forwardOut('127.0.0.1', 0, internalConfig.host, internalConfig.port, (err, stream) => {
                            if (err) return reject(err);

                            const internalConn = new Client();
                            internalConn.on('ready', async () => {
                                console.log(chalk.green('✔ Connected to Kafka Node.'));

                                try {
                                    // Perform Health Check
                                    console.log(chalk.yellow('\n[Health] Checking disk space...'));
                                    const health = await executeCommand(internalConn, 'df -h / | tail -1');
                                    console.log(chalk.white(`Disk Status: ${health.stdout.trim()}`));

                                    const diskUsageMatch = health.stdout.match(/(\d+)%/);
                                    const diskUsage = diskUsageMatch ? parseInt(diskUsageMatch[1]) : 0;

                                    if (diskUsage > 95) {
                                        console.log(chalk.red('\n🛑 CRITICAL: Disk usage is extremely high!'));
                                        console.log(chalk.bold.red('ABORTING: Server health is not good. Please ask DevOps team to check server.'));
                                        internalConn.end();
                                        return resolve();
                                    }

                                    let targetLogFile = '';

                                    if (isDirectDownload) {
                                        console.log(chalk.blue('\n[System] Searching for existing log files in /home/ubuntu...'));
                                        const lsResult = await executeCommand(internalConn, 'ls -1 /home/ubuntu/*.log');
                                        const files = lsResult.stdout.split('\n').filter(f => f.trim()).map(f => f.trim());

                                        if (files.length === 0) {
                                            console.log(chalk.red('No existing .log files found.'));
                                            internalConn.end();
                                            return resolve();
                                        }

                                        const { selectedFile } = await inquirer.prompt([
                                            {
                                                type: 'list',
                                                name: 'selectedFile',
                                                message: 'Select a log file to download:',
                                                choices: files
                                            }
                                        ]);
                                        targetLogFile = selectedFile;
                                    } else {
                                        // Map environment from main menu to Kafka config
                                        const environment = selectedEnvironment === 'hertz' ? 'PROD' : 'SANDBOX';

                                        const { channel } = await inquirer.prompt([
                                            {
                                                type: 'list',
                                                name: 'channel',
                                                message: `Select ${environment === 'PROD' ? 'Hertz' : 'Sandbox'} Channel:`,
                                                choices: [
                                                    { name: '📊 Status Channel', value: 'STATUS' },
                                                    { name: '🛣️ Journey Channel', value: 'JOURNEY' }
                                                ]
                                            }
                                        ]);

                                        const { duration } = await inquirer.prompt([
                                            {
                                                type: 'list',
                                                name: 'duration',
                                                message: 'Select Kafka consumption duration (Max 5 mins):',
                                                choices: [
                                                    { name: '⏱ 1.5 Minutes', value: 90000 },
                                                    { name: '⏱ 3.0 Minutes', value: 180000 },
                                                    { name: '⏱ 5.0 Minutes', value: 300000 }
                                                ]
                                            }
                                        ]);

                                        // --- Configuration Mapping ---
                                        let bootstrapServers, topic, configFile, baseFileName;
                                        const timestamp = new Date().toISOString().replace(/[-:T]/g, '').split('.')[0];

                                        if (environment === 'PROD') {
                                            bootstrapServers = 'b-2-public.nccmskhertzcluster.h3hb9r.c11.kafka.us-west-2.amazonaws.com:9196,b-3-public.nccmskhertzcluster.h3hb9r.c11.kafka.us-west-2.amazonaws.com:9196,b-1-public.nccmskhertzcluster.h3hb9r.c11.kafka.us-west-2.amazonaws.com:9196';
                                            configFile = 'admin_sasl.properties';
                                            if (channel === 'STATUS') {
                                                topic = 'ncc-nna-hertz-status-channel';
                                                baseFileName = `hertz_status_${timestamp}.log`;
                                            } else {
                                                topic = 'ncc-nna-hertz-journey-channel';
                                                baseFileName = `hertz_journey_${timestamp}.log`;
                                            }
                                        } else {
                                            bootstrapServers = 'b-1.nccmskhertzsandboxclu.bfytqn.c11.kafka.us-west-2.amazonaws.com:9096,b-3.nccmskhertzsandboxclu.bfytqn.c11.kafka.us-west-2.amazonaws.com:9096,b-2.nccmskhertzsandboxclu.bfytqn.c11.kafka.us-west-2.amazonaws.com:9096';
                                            configFile = 'hertz_sandbox.properties';
                                            if (channel === 'STATUS') {
                                                topic = 'ncc-nna-hertz-sandbox-status-channel';
                                                baseFileName = `hertz_sandbox_status_${timestamp}.log`;
                                            } else {
                                                topic = 'ncc-nna-hertz-sandbox-journey-channel';
                                                baseFileName = `hertz_sandbox_journey_${timestamp}.log`;
                                            }
                                        }

                                        targetLogFile = `/home/ubuntu/${baseFileName}`;
                                        const kafkaCmd = `cd /home/ubuntu/kafka && ./bin/kafka-console-consumer.sh --bootstrap-server ${bootstrapServers} --topic ${topic} --group ncc_test_group --consumer.config ${configFile} --property print.partition=true > ${targetLogFile}`;

                                        console.log(chalk.magenta(`\n🚀 Starting Kafka Consumer [Target: ${baseFileName}]...`));
                                        console.log(chalk.cyan(`   Environment: ${environment}`));
                                        console.log(chalk.cyan(`   Topic      : ${topic}`));
                                        console.log(chalk.gray(`   Timer set for ${duration / 60000} minutes. Please wait...`));

                                        internalConn.exec(kafkaCmd, (err, stream) => {
                                            if (err) console.error(chalk.red('Kafka Execution Error:'), err);
                                        });

                                        await new Promise(res => setTimeout(res, duration));
                                        await executeCommand(internalConn, 'pkill -f kafka-console-consumer');
                                        console.log(chalk.green(`\n✔ Consumption complete. Kafka process stopped.`));
                                    }

                                    // Final check before SFTP
                                    const fileDetails = await executeCommand(internalConn, `ls -lh ${targetLogFile}`);
                                    console.log(chalk.cyan('\n--- File Details ---'));
                                    console.log(chalk.white(`Path: ${targetLogFile}`));
                                    console.log(chalk.white(`Info: ${fileDetails.stdout.trim()}`));

                                    const { download } = await inquirer.prompt([
                                        {
                                            type: 'confirm',
                                            name: 'download',
                                            message: 'Server health is verified. Would you like to download this file?',
                                            default: true
                                        }
                                    ]);

                                    if (download) {
                                        console.log(chalk.magenta(`\n[SFTP] Transferring file...`));

                                        await new Promise((resDownload, rejDownload) => {
                                            internalConn.sftp((err, sftp) => {
                                                if (err) return rejDownload(err);

                                                const fileNameOnly = path.basename(targetLogFile);
                                                const logsFolder = path.join(process.cwd(), 'logs');
                                                if (!fs.existsSync(logsFolder)) fs.mkdirSync(logsFolder);
                                                const localPath = path.join(logsFolder, fileNameOnly);

                                                sftp.fastGet(targetLogFile, localPath, {
                                                    step: (total_transferred, chunk, total) => {
                                                        const p = Math.round((total_transferred / total) * 100);
                                                        process.stdout.write(`\r[Progress] ${p}% downloaded...`);
                                                    }
                                                }, (err) => {
                                                    if (err) rejDownload(err);
                                                    else {
                                                        console.log(chalk.green(`\n✔ Download successful: ${localPath}`));
                                                        resDownload();
                                                    }
                                                });
                                            });
                                        });

                                        const { autoAnalyze } = await inquirer.prompt([
                                            {
                                                type: 'confirm',
                                                name: 'autoAnalyze',
                                                message: 'Download complete. Would you like to analyze this file now?',
                                                default: true
                                            }
                                        ]);

                                        if (autoAnalyze) {
                                            const downloadedPath = path.join(path.join(process.cwd(), 'logs'), path.basename(targetLogFile));
                                            await analyzeLogFile(downloadedPath);
                                        }
                                    }

                                    internalConn.end();
                                    resolve();
                                } catch (e) {
                                    reject(e);
                                }
                            });

                            internalConn.on('error', reject);
                            internalConn.connect({
                                sock: stream,
                                username: internalConfig.username,
                                privateKey: internalKey
                            });
                        });
                    });
                });
            }).on('error', reject).connect(bastionConfig);
        });
    } catch (err) {
        console.error(chalk.red('\n[Error] SSH Chain failed:'), err.message);
    } finally {
        bastionConn.end();
    }

    await pause();
}

/**
 * 🔍 Format Detection & Normalization
 * Detects whether log is Hertz or Echose format and normalizes to common structure
 */
function normalizeLogEntry(data) {
    // Detect Echose format: has 'attributes' array and 'payload.body.serviceName'
    if (data.attributes && Array.isArray(data.attributes) && data.payload?.body?.serviceName) {
        // Echose format - convert to Hertz-like structure
        const normalized = {
            event: data.payload.body.serviceName, // Map serviceName to event
            payload: {
                sentAt: data.payload.sentAt,
                body: {
                    ...data.payload.body,
                    vin: data.payload.body.vin
                }
            }
        };

        // Handle specific Echose event types
        if (data.payload.body.serviceName === 'VEHICLE_MILEAGE') {
            normalized.payload.body.odometer = data.payload.body.mileageData?.mileage?.mileage;
        } else if (data.payload.body.serviceName === 'VEHICLE_FUEL_STATUS') {
            normalized.payload.body.distanceToEmpty = data.payload.body.fuelStatusData?.fuelStatus?.distanceToEmpty;
            normalized.payload.body.fuelLevel = data.payload.body.fuelStatusData?.fuelStatus?.fuelLevel;
        } else if (data.payload.body.serviceName === 'VEHICLE_TIRE_PRESSURE') {
            normalized.payload.body.tirePressure = data.payload.body.tirePressureData?.tirePressure;
        } else if (data.payload.body.serviceName === 'JOURNEY_COMPLETE_DATA') {
            // Map journey data
            const journey = data.payload.body;
            normalized.event = journey.status === 'INITIATED' ? 'JOURNEY_INITIATED' : 'JOURNEY_COMPLETED';
            normalized.payload.body = {
                ...journey,
                startTimestamp: journey.startTimestamp,
                status: journey.status,
                location: journey.startLocation || journey.endLocation
            };
        }

        return normalized;
    }

    // Already Hertz format or unknown - return as-is
    return data;
}

/**
 * 📊 Logic to Analyze Kafka Logs & Convert to CSV (True Stream Processing)
 * - Zero memory overhead: process line-by-line and write-directly-to-disk
 * - Solves "Heap Limit" crashes for multi-gigabyte logs
 */
async function analyzeLogFile(logFilePath) {
    console.log(chalk.cyan(`\n[Analysis] Processing: ${path.basename(logFilePath)}...`));

    const fileName = path.basename(logFilePath, path.extname(logFilePath));
    const analysisFolder = path.join(path.dirname(logFilePath), `${fileName}_analysis`);

    // Clean start
    if (fs.existsSync(analysisFolder)) {
        fs.rmSync(analysisFolder, { recursive: true, force: true });
    }
    fs.mkdirSync(analysisFolder);

    // Prepare Master CSV Stream
    const csvPath = path.join(analysisFolder, `${fileName}_master.csv`);
    const csvStream = fs.createWriteStream(csvPath);

    // Standard Headers (Streaming requires fixed headers roughly)
    const masterHeaders = [
        'vin', 'timestamp', 'readable_date', 'Type', 'event', 'journeyStatus',
        'latitude', 'longitude', 'odometer', 'fuelLevel', 'fuelConsumed',
        'distanceCovered', 'distanceToEmpty', 'avgSpeed', 'idlingTime',
        'tireStatus', 'rpmEvents', 'sentAt'
    ];
    csvStream.write(masterHeaders.join(',') + '\n');

    // Intelligence State (Aggregated in Memory)
    const vinStats = {};
    const uniqueVins = new Set();
    let recordsCount = 0;

    // Stream Reading
    const fileStream = fs.createReadStream(logFilePath);
    const rl = require('readline').createInterface({
        input: fileStream,
        crlfDelay: Infinity
    });

    console.log(chalk.yellow('🔄 Streaming log to data buffer (Memory Safe Mode)...'));
    let linesCount = 0;

    try {
        for await (const line of rl) {
            linesCount++;
            if (!line.trim()) continue;

            try {
                // Flexible Parsing
                let jsonPart = line.trim();
                if (line.includes('Partition:')) {
                    const match = line.match(/Partition:(\d+)\s+(.+)$/);
                    if (match) jsonPart = match[2];
                } else if (line.includes('\t')) {
                    jsonPart = line.split('\t')[1];
                } else if (line.includes('  {')) {
                    jsonPart = line.substring(line.indexOf('{'));
                }

                if (jsonPart && jsonPart.startsWith('{')) {
                    let data = JSON.parse(jsonPart);

                    // Normalize format (Echose → Hertz)
                    data = normalizeLogEntry(data);

                    const flattened = flattenObject(data);

                    // Helper to extract values
                    const findVal = (baseName) => {
                        const lowerTarget = baseName.toLowerCase();
                        const foundKey = Object.keys(flattened).find(k => k.toLowerCase().endsWith(lowerTarget + '_value') || k.toLowerCase().endsWith(lowerTarget));
                        return foundKey ? flattened[foundKey] : '';
                    };

                    // Extract Key Fields
                    const timestamp = flattened['payload_body_startTimestamp'] || flattened['payload_body_sentAt'] || flattened['payload_sentAt'] || flattened['sentAt'] || '';
                    const vin = String(flattened['payload_body_vin'] || flattened['vin'] || 'Unknown').trim();
                    if (!vin || vin === 'Unknown') continue; // Skip noise

                    uniqueVins.add(vin);

                    // Build Row
                    const row = {
                        vin,
                        timestamp,
                        readable_date: (timestamp && !isNaN(timestamp)) ? new Date(Number(timestamp)).toLocaleString() : '',
                        Type: (flattened['event'] || '').includes('JOURNEY') ? 'JOURNEY' : 'STATUS',
                        event: flattened['event'] || '',
                        journeyStatus: flattened['payload_body_status'] || '',
                        latitude: flattened['payload_body_location_coordinates_latitude'] || '',
                        longitude: flattened['payload_body_location_coordinates_longitude'] || '',
                        odometer: findVal('odometer'),
                        fuelLevel: findVal('fuelLevel'),
                        fuelConsumed: findVal('fuelConsumed'),
                        distanceCovered: findVal('distanceCovered'),
                        distanceToEmpty: findVal('distanceToEmpty'),
                        avgSpeed: flattened['payload_body_averageSpeed_value'] || '',
                        idlingTime: flattened['payload_body_idlingTime_value'] || '',
                        tireStatus: Object.keys(flattened).some(k => k.includes('tire') && String(flattened[k]).includes('FLAT')) ? 'FLAT_TIRE' : 'OK',
                        rpmEvents: (Number(flattened['payload_body_driverPerformance_rpmExceeds3000'] || 0) + Number(flattened['payload_body_driverPerformance_rpmExceeds4000'] || 0)),
                        sentAt: flattened['sentAt'] || ''
                    };

                    // 📝 Write to CSV immediately
                    const csvLine = masterHeaders.map(h => {
                        const val = String(row[h] || '').replace(/"/g, '""');
                        return val.includes(',') ? `"${val}"` : val;
                    }).join(',');
                    csvStream.write(csvLine + '\n');

                    // 🧠 Update Intelligence State (In-Memory Aggregation)
                    if (!vinStats[vin]) {
                        vinStats[vin] = {
                            vin,
                            count: 0,
                            journeyCount: 0,
                            stuckJourneys: 0,
                            totalDist: 0,
                            totalFuel: 0,
                            totalIdle: 0,
                            maxSpeed: 0,
                            rpmEvents: 0,
                            anomalies: [],
                            tireRisks: 0,
                            minOdo: Infinity,
                            maxOdo: -Infinity,
                            lastDTE: 0
                        };
                    }

                    const stats = vinStats[vin];
                    stats.count++;

                    if (row.Type === 'JOURNEY') {
                        stats.journeyCount++;
                        if (Number(row.distanceCovered) > 0) stats.totalDist += Number(row.distanceCovered);
                        if (row.journeyStatus === 'INITIATED') stats.stuckJourneys++; // Temp add
                        if (row.journeyStatus === 'COMPLETED') stats.stuckJourneys--; // Resolve
                        if (Number(row.distanceCovered) === 0 && row.journeyStatus === 'COMPLETED') stats.anomalies.push('Ghost Trip');
                    } else {
                        // Odometer fallback
                        if (row.odometer && !isNaN(row.odometer)) {
                            const o = Number(row.odometer);
                            if (o < stats.minOdo) stats.minOdo = o;
                            if (o > stats.maxOdo) stats.maxOdo = o;
                        }
                    }

                    if (Number(row.fuelConsumed) > 0) stats.totalFuel += Number(row.fuelConsumed);
                    if (Number(row.idlingTime) > 0) stats.totalIdle += Number(row.idlingTime);
                    if (Number(row.avgSpeed) > stats.maxSpeed) stats.maxSpeed = Number(row.avgSpeed);
                    stats.rpmEvents += row.rpmEvents;
                    if (row.tireStatus === 'FLAT_TIRE') stats.tireRisks++;
                    if (row.distanceToEmpty) stats.lastDTE = Number(row.distanceToEmpty);

                    recordsCount++;

                } else {
                    // Not a valid JSON line
                }
            } catch (e) { /* Skip bad lines */ }

            if (linesCount % 100000 === 0) {
                process.stdout.write(`\r   [Scanning] Processed ${linesCount.toLocaleString()} lines...`);
                if (global.gc && linesCount % 500000 === 0) global.gc();
            }
        }

        csvStream.end();
        console.log(chalk.green(`\n\n✔ Analysis Complete!`));
        console.log(`   - Master CSV: ${csvPath}`);
        console.log(`   - Records: ${recordsCount.toLocaleString()}`);
        console.log(`   - Unique VINs: ${uniqueVins.size}`);

        // --- 7. Intelligent Analysis Strategy ---
        const { analysisStrategy } = await inquirer.prompt([
            {
                type: 'list',
                name: 'analysisStrategy',
                message: '🧠 Choose Analysis Strategy:',
                choices: [
                    { name: '📊 Full Fleet Intelligence (All VINs)', value: 'all' },
                    { name: '🎯 Target Specific VINs (Create Targeted CSV)', value: 'specific' },
                    { name: '❌ Done (Exit)', value: 'skip' }
                ]
            }
        ]);

        if (analysisStrategy === 'skip') return await pause();

        // Handle "Targeted" by re-scanning (Memory Safe)
        let finalStats = Object.values(vinStats);

        if (analysisStrategy === 'specific') {
            const targetVins = await getTargetVinsFromInput();
            if (targetVins.length > 0) {
                console.log(chalk.cyan(`\n[Filtering] Re-scanning log for ${targetVins.length} target vehicles...`));

                const targetCsvPath = path.join(analysisFolder, 'targeted_vins_telemetry.csv');
                const targetStream = fs.createWriteStream(targetCsvPath);
                targetStream.write(masterHeaders.join(',') + '\n');

                const rs = fs.createReadStream(logFilePath);
                const rl2 = require('readline').createInterface({ input: rs, crlfDelay: Infinity });

                for await (const line of rl2) {
                    if (line.includes('{')) {
                        const rawVinMatch = line.match(/(?:vin["']?\s*[:=]\s*["']?)([\w]+)/i);
                        const rawVin = rawVinMatch ? rawVinMatch[1] : null;
                        if (rawVin && targetVins.includes(rawVin)) {
                            // Re-parse the line to ensure correct CSV formatting for the targeted file
                            let jsonPart = line.trim();
                            if (line.includes('Partition:')) {
                                const match = line.match(/Partition:(\d+)\s+(.+)$/);
                                if (match) jsonPart = match[2];
                            } else if (line.includes('\t')) {
                                jsonPart = line.split('\t')[1];
                            } else if (line.includes('  {')) {
                                jsonPart = line.substring(line.indexOf('{'));
                            }

                            if (jsonPart && jsonPart.startsWith('{')) {
                                const data = JSON.parse(jsonPart);
                                const flattened = flattenObject(data);

                                const findVal = (baseName) => {
                                    const lowerTarget = baseName.toLowerCase();
                                    const foundKey = Object.keys(flattened).find(k => k.toLowerCase().endsWith(lowerTarget + '_value') || k.toLowerCase().endsWith(lowerTarget));
                                    return foundKey ? flattened[foundKey] : '';
                                };

                                const timestamp = flattened['payload_body_startTimestamp'] || flattened['payload_body_sentAt'] || flattened['payload_sentAt'] || flattened['sentAt'] || '';
                                const row = {
                                    vin: String(flattened['payload_body_vin'] || flattened['vin'] || 'Unknown').trim(),
                                    timestamp,
                                    readable_date: (timestamp && !isNaN(timestamp)) ? new Date(Number(timestamp)).toLocaleString() : '',
                                    Type: (flattened['event'] || '').includes('JOURNEY') ? 'JOURNEY' : 'STATUS',
                                    event: flattened['event'] || '',
                                    journeyStatus: flattened['payload_body_status'] || '',
                                    latitude: flattened['payload_body_location_coordinates_latitude'] || '',
                                    longitude: flattened['payload_body_location_coordinates_longitude'] || '',
                                    odometer: findVal('odometer'),
                                    fuelLevel: findVal('fuelLevel'),
                                    fuelConsumed: findVal('fuelConsumed'),
                                    distanceCovered: findVal('distanceCovered'),
                                    distanceToEmpty: findVal('distanceToEmpty'),
                                    avgSpeed: flattened['payload_body_averageSpeed_value'] || '',
                                    idlingTime: flattened['payload_body_idlingTime_value'] || '',
                                    tireStatus: Object.keys(flattened).some(k => k.includes('tire') && String(flattened[k]).includes('FLAT')) ? 'FLAT_TIRE' : 'OK',
                                    rpmEvents: (Number(flattened['payload_body_driverPerformance_rpmExceeds3000'] || 0) + Number(flattened['payload_body_driverPerformance_rpmExceeds4000'] || 0)),
                                    sentAt: flattened['sentAt'] || ''
                                };
                                const csvLine = masterHeaders.map(h => {
                                    const val = String(row[h] || '').replace(/"/g, '""');
                                    return val.includes(',') ? `"${val}"` : val;
                                }).join(',');
                                targetStream.write(csvLine + '\n');
                            }
                        }
                    }
                }
                await new Promise(resolve => targetStream.end(resolve));
                console.log(chalk.green(`✔ Targeted Telemetry CSV created: ${targetCsvPath}`));

                finalStats = finalStats.filter(s => targetVins.includes(s.vin));
            } else {
                console.log(chalk.red('\n⚠ No target VINs found in input_vins folder. Defaulting to all.'));
            }
        }

        // --- 8. Run Intelligence Engine ---
        console.log(chalk.magenta('\n🚀 Launching Intelligence Engine...'));
        const summary = runIntelligenceEngine(finalStats, analysisFolder);

        // --- 9. AI Insight ---
        const { runAI } = await inquirer.prompt([{
            type: 'confirm',
            name: 'runAI',
            message: '🤖 Run AI Fleet Insight (Gemini)?',
            default: true
        }]);

        if (runAI) {
            await runAIInsight(analysisFolder, path.join(analysisFolder, 'fleet_intelligence_summary.csv'));
        }

        // Final Summary
        const summaryText = [
            `Analysis Report for ${fileName}`,
            `Generated on: ${new Date().toLocaleString()}`,
            `Focus: ${analysisStrategy === 'specific' ? 'Targeted VINs' : 'Full Fleet'}`,
            `Output Folder: ${analysisFolder}`,
            `Master CSV: ${csvPath}`,
            analysisStrategy === 'specific' ? `Targeted CSV: ${analysisFolder}\\targeted_vins_telemetry.csv` : '',
            `\nFleet Overview:`,
            `- Total Distance: ${summary.totalDistance.toFixed(2)} MI`,
            `- Journeys: ${summary.totalJourneys}`,
            `- High Risk VINs: ${summary.criticalTires} (Tires) / ${summary.stuckJourneys} (Stall)`
        ].filter(v => v).join('\n');

        fs.writeFileSync(path.join(analysisFolder, 'summary.txt'), summaryText);
        console.log(chalk.white(`\n--- Run Summary ---\n${summaryText}`));

    } catch (err) {
        console.error(chalk.red('\n[Error] Analysis failed:'), err.message);
    }

    await pause();
}

/**
 * Reads VINs from any CSV file found in the input_vins directory
 */
async function getTargetVinsFromInput() {
    const inputDir = path.join(process.cwd(), 'input_vins');
    if (!fs.existsSync(inputDir)) fs.mkdirSync(inputDir);

    const files = fs.readdirSync(inputDir).filter(f => f.endsWith('.csv'));
    if (files.length === 0) return [];

    const targetVins = new Set();
    for (const file of files) {
        const content = fs.readFileSync(path.join(inputDir, file), 'utf8');
        const lines = content.split('\n');
        lines.forEach(line => {
            const parts = line.split(',');
            // We assume the first column or any column matching a 17-char pattern is a VIN
            parts.forEach(p => {
                const clean = p.trim().replace(/"/g, '');
                if (clean.length === 17) targetVins.add(clean);
            });
        });
    }
    return Array.from(targetVins);
}

/**
 * 🧠 VIN Intelligence Engine (Optimized for Large Data)
 * Performs 16 distinct analysis types based on user selection
 */
function runIntelligenceEngine(records, folder, selectedMetrics = ['ALL']) {
    const vinGroups = {};
    const isAll = selectedMetrics.includes('ALL');
    const stats = { totalJourneys: 0, stuckJourneys: 0, criticalTires: 0, totalDistance: 0 };

    records.forEach(r => {
        if (!vinGroups[r.vin]) vinGroups[r.vin] = [];
        vinGroups[r.vin].push({
            Type: r.Type,
            timestamp: r.timestamp,
            journeyStatus: r.journeyStatus,
            distanceCovered: r.distanceCovered,
            fuelConsumed: r.fuelConsumed,
            distanceToEmpty: r.distanceToEmpty,
            odometer: r.odometer,
            avgSpeed: r.payload_body_averageSpeed_value,
            idlingTime: r.payload_body_idlingTime_value,
            rpm3: r.payload_body_driverPerformance_rpmExceeds3000,
            rpm4: r.payload_body_driverPerformance_rpmExceeds4000,
            tireStatusKeys: r._tireKeys ? Object.values(r._tireKeys) : []
        });
    });

    const vinAnalysis = [];

    for (const vin in vinGroups) {
        const history = vinGroups[vin];
        const journeys = history.filter(r => r.Type === 'JOURNEY');

        const report = {
            vin,
            journeyCount: journeys.length,
            stuckJourneys: 0,
            totalDistance: 0,
            totalDuration: 0,
            totalFuelConsumed: 0,
            totalIdling: 0,
            avgSpeed: 0,
            tireStatus: 'OK',
            driverScore: 100,
            odometerIntegrity: 'PASS',
            riskLevel: 'LOW',
            anomalies: [],
            profiling: 'NORMAL'
        };

        // 1. Journey Count
        if (isAll || selectedMetrics.includes('COUNT')) stats.totalJourneys += journeys.length;

        // 2 & 16. Journey State & Complete Analysis
        if (isAll || selectedMetrics.includes('STATE')) {
            const initiated = journeys.filter(j => j.journeyStatus === 'INITIATED').length;
            const completed = journeys.filter(j => j.journeyStatus === 'COMPLETED').length;
            report.stuckJourneys = initiated - completed;
            if (report.stuckJourneys > 0) {
                stats.stuckJourneys += report.stuckJourneys;
                report.anomalies.push(`Stuck Journeys: ${report.stuckJourneys}`);
            }
        }

        // 3. Distance Analysis
        if (isAll || selectedMetrics.includes('DISTANCE')) {
            if (journeys.length > 0) {
                journeys.forEach(j => {
                    const dist = parseFloat(j.distanceCovered) || 0;
                    report.totalDistance += dist;
                });
            } else if (history.length > 1) {
                const odos = history.map(h => parseFloat(h.odometer)).filter(o => !isNaN(o));
                if (odos.length >= 2) report.totalDistance = Math.max(...odos) - Math.min(...odos);
            }
            stats.totalDistance += report.totalDistance;
        }

        // 4 & 7. Duration & Idling Behavior
        if (isAll || selectedMetrics.includes('DURATION') || selectedMetrics.includes('IDLE')) {
            history.forEach(r => {
                if (r.idlingTime) report.totalIdling += parseFloat(r.idlingTime);
            });
            if (history.length > 1) {
                const ts = history.map(h => Number(h.timestamp)).filter(t => !isNaN(t) && t > 0);
                if (ts.length >= 2) report.totalDuration = (Math.max(...ts) - Math.min(...ts)) / 60000;
            }
        }

        // 5 & 6. Speed & Fuel Efficiency
        if (isAll || selectedMetrics.includes('SPEED') || selectedMetrics.includes('FUEL_EFF')) {
            let totalSpeed = 0, speedCount = 0;
            const dataUsed = journeys.length > 0 ? journeys : history;
            dataUsed.forEach(j => {
                if (j.avgSpeed) {
                    const s = parseFloat(j.avgSpeed);
                    totalSpeed += s;
                    speedCount++;
                    if (s > 85) report.anomalies.push(`High Speed: ${s} MPH`);
                }
                if (j.fuelConsumed) report.totalFuelConsumed += parseFloat(j.fuelConsumed);
            });
            report.avgSpeed = speedCount > 0 ? (totalSpeed / speedCount).toFixed(2) : 0;
            report.fuelEfficiency = report.totalFuelConsumed > 0 ? (report.totalDistance / report.totalFuelConsumed).toFixed(2) : 'N/A';
        }

        // 8. Odometer Integrity
        if (isAll || selectedMetrics.includes('ODO')) {
            const odos = history.map(h => parseFloat(h.odometer)).filter(o => !isNaN(o));
            if (odos.length >= 2) {
                const delta = Math.max(...odos) - Math.min(...odos);
                const variance = Math.abs(delta - report.totalDistance);
                if (variance > 5) {
                    report.odometerIntegrity = 'FAIL';
                    report.anomalies.push(`Odo Variance: ${variance.toFixed(1)} MI`);
                }
            }
        }

        // 9. Tire Health Analysis
        if (isAll || selectedMetrics.includes('TIRE')) {
            let flatCount = 0;
            history.forEach(r => {
                if (r.tireStatusKeys) {
                    r.tireStatusKeys.forEach(status => {
                        if (status === 'FLAT_TIRE') flatCount++;
                        if (status === 'LOW_PRESSURE') report.tireStatus = 'WARNING';
                    });
                }
            });
            if (flatCount > 0) {
                report.tireStatus = flatCount >= 2 ? 'CRITICAL' : 'WARNING';
                if (report.tireStatus === 'CRITICAL') stats.criticalTires++;
                report.anomalies.push(`Tire Warning: ${report.tireStatus}`);
            }
        }

        // 13. Short / Ghost Trip Detection
        if (isAll || selectedMetrics.includes('GHOST')) {
            journeys.forEach(j => {
                const dist = parseFloat(j.distanceCovered) || 0;
                if (dist === 0 && j.journeyStatus === 'COMPLETED') report.anomalies.push('GHOST TRIP');
                else if (dist > 0 && dist < 0.2) report.anomalies.push('Short Trip Detection');
            });
        }

        // 14. Data Quality Analysis
        if (isAll || selectedMetrics.includes('QUALITY')) {
            const missing = [];
            if (!report.totalDistance && journeys.length > 0) missing.push('Distance');
            if (history.every(h => isNaN(parseFloat(h.odometer)))) missing.push('Odometer');
            if (missing.length > 0) report.anomalies.push(`Missing Data: ${missing.join(', ')}`);
        }

        // 15. VIN Behavior Profiling
        if (isAll || selectedMetrics.includes('PROFILE')) {
            if (report.totalIdling > 60) report.profiling = 'HIGH_IDLE';
            if (parseFloat(report.avgSpeed) > 75) report.profiling = 'SPEEDER';
            if (report.anomalies.length > 4) report.profiling = 'ABNORMAL';
        }

        // 10. Driver Behavior
        if (isAll || selectedMetrics.includes('DRIVER')) {
            let rpmEvents = 0;
            history.forEach(r => {
                rpmEvents += (parseInt(r.rpm3) || 0) + (parseInt(r.rpm4) || 0);
            });
            if (rpmEvents > 10) {
                report.driverScore -= Math.min(rpmEvents, 50);
                report.anomalies.push(`RPM Events: ${rpmEvents}`);
            }
        }

        // 12. Fuel Range Risk
        if (isAll || selectedMetrics.includes('DTE_RISK')) {
            const lastDTE = parseFloat(history[history.length - 1].distanceToEmpty);
            if (!isNaN(lastDTE) && lastDTE < 40) {
                report.riskLevel = 'HIGH';
                report.anomalies.push(`Low Fuel Risk: ${lastDTE} MI`);
            }
        }

        vinAnalysis.push(report);
    }

    // --- Outputs ---
    const intelCsvPath = path.join(folder, 'fleet_intelligence_summary.csv');
    const intelHeaders = ['vin', 'journeyCount', 'totalDistance', 'totalDuration', 'avgSpeed', 'fuelEfficiency', 'totalIdling', 'tireStatus', 'driverScore', 'riskLevel', 'profiling', 'anomalies'];
    const csvLines = [intelHeaders.join(',')];
    vinAnalysis.forEach(row => {
        csvLines.push(intelHeaders.map(h => Array.isArray(row[h]) ? `"${row[h].join('; ')}"` : row[h]).join(','));
    });
    fs.writeFileSync(intelCsvPath, csvLines.join('\n'));

    const highlightsPath = path.join(folder, 'intelligence_highlights.txt');
    const highlights = [
        `=== FLEET INTELLIGENCE REPORT ===`,
        `Metrics Analyzed: All 16 Intelligence Modules`,
        `Total Fleet Distance: ${stats.totalDistance.toFixed(2)} MI`,
        `Total Fleet Journeys: ${stats.totalJourneys}`,
        `Stuck/Stalled Trips: ${stats.stuckJourneys}`,
        `Critical Health Alerts: ${stats.criticalTires}`,
        `\nTop Actionable VINs:`,
        ...vinAnalysis.filter(v => v.riskLevel === 'HIGH' || v.tireStatus === 'CRITICAL' || v.anomalies.length > 0).slice(0, 20).map(v => `- [${v.vin}] Status: ${v.tireStatus}, Prof: ${v.profiling}, Risk: ${v.riskLevel}, Error: ${v.anomalies[0] || 'N/A'}`)
    ].join('\n');
    fs.writeFileSync(highlightsPath, highlights);

    return stats;
}

const delay = (ms) => new Promise(resolve => setTimeout(resolve, ms));

/**
 * 🤖 Gemini AI Executive Insight (Optimized Streaming with Retry)
 */
async function runAIInsight(analysisFolder, csvPath) {
    const { GoogleGenerativeAI } = require("@google/generative-ai");
    const readline = require('readline');
    require('dotenv').config();

    const apiKey = process.env.GEMINI_API_KEY;
    if (!apiKey) {
        console.log(chalk.yellow('\n⚠ GEMINI_API_KEY not found in .env. AI Analysis skipped.'));
        return;
    }

    try {
        console.log(chalk.cyan('\n🤖 Generating AI Executive Insights with Gemini...'));
        const genAI = new GoogleGenerativeAI(apiKey);

        const highlights = fs.readFileSync(path.join(analysisFolder, 'intelligence_highlights.txt'), 'utf8');
        let csvSample = '';
        if (fs.existsSync(csvPath)) {
            const rl = readline.createInterface({ input: fs.createReadStream(csvPath), crlfDelay: Infinity });
            let lineCount = 0;
            for await (const line of rl) {
                csvSample += line + '\n';
                if (++lineCount >= 50) break;
            }
        }

        const prompt = `
        You are a Master Fleet Intelligence Consultant. Analyze this telematics dataset.
        
        FLEET HIGHLIGHTS:
        ${highlights}
        
        SAMPLE METRICS:
        ${csvSample}
        
        Provide an executive report:
        1. **Urgent Maintenance**: VINs with flats or mechanical warnings.
        2. **Risk Analysis**: Flag ghost trips or odometer integrity issues.
        3. **Behavior Performance**: Grade the drivers.
        4. **Action Items**: 3 strategic steps to improve fleet health.
        `;

        const modelsToTry = ["gemini-1.5-flash", "gemini-1.5-pro", "gemini-2.0-flash", "gemini-2.0-flash-exp"];
        let result = null;

        for (const modelName of modelsToTry) {
            console.log(chalk.gray(`   - Attempting analysis with ${modelName}...`));
            let attempts = 0;
            const maxAttempts = 2;

            while (attempts < maxAttempts) {
                try {
                    const model = genAI.getGenerativeModel({ model: modelName });
                    result = await model.generateContent(prompt);
                    if (result) break;
                } catch (err) {
                    attempts++;
                    if (err.message.includes('429')) {
                        const waitTime = attempts * 30000; // 30s, then 60s
                        console.log(chalk.yellow(`   ⚠ Quota limit (429) for ${modelName}. Backoff: Waiting ${waitTime / 1000}s (Attempt ${attempts}/${maxAttempts})...`));
                        await delay(waitTime);
                    } else {
                        console.log(chalk.yellow(`   ⚠ ${modelName} failed: ${err.message.substring(0, 50)}...`));
                        break; // Go to next model for non-quota errors
                    }
                }
            }
            if (result) break;
        }

        if (!result) throw new Error("All models failed after backoff retries. Your Free Tier quota is likely fully exhausted for today.");

        const aiText = result.response.text();
        const aiFile = path.join(analysisFolder, 'AI_EXECUTIVE_INSIGHTS.md');
        fs.writeFileSync(aiFile, aiText);
        console.log(chalk.green(`\n✔ AI Executive Insights successfully saved: ${aiFile}`));
    } catch (err) {
        console.error(chalk.red('\n[AI Error] Gemini Intelligence engine failed:'), err.message);
    }
}

/** 
 * Helper to flatten nested JSON objects 
 */
function flattenObject(obj, prefix = '') {
    const flattened = {};
    for (const key in obj) {
        if (typeof obj[key] === 'object' && obj[key] !== null && !Array.isArray(obj[key])) {
            Object.assign(flattened, flattenObject(obj[key], `${prefix}${key}_`));
        } else {
            flattened[`${prefix}${key}`] = obj[key];
        }
    }
    return flattened;
}

function pause() {
    return new Promise(resolve => {
        const rl = require('readline').createInterface({
            input: process.stdin,
            output: process.stdout
        });
        rl.question('\nPress Enter to return to menu...', () => {
            rl.close();
            resolve();
        });
    });
}

async function handleDataSegregation() {
    console.log(chalk.blue('\n[System] Checking logs directory...'));
    const logsDir = path.join(process.cwd(), 'logs');

    if (!fs.existsSync(logsDir)) {
        console.log(chalk.red('No logs folder found.'));
        await pause();
        return;
    }

    const files = fs.readdirSync(logsDir).filter(f => f.endsWith('.log'));
    if (files.length === 0) {
        console.log(chalk.red('\nNo .log files found in the logs directory.'));
        await pause();
        return;
    }

    const { selectedLog } = await inquirer.prompt([
        {
            type: 'list',
            name: 'selectedLog',
            message: 'Select a log file to segregate:',
            choices: files
        }
    ]);

    const logFilePath = path.join(logsDir, selectedLog);
    const targetVinsArray = await getTargetVinsFromInput();
    const targetVins = new Set(targetVinsArray);

    if (targetVins.size === 0) {
        console.log(chalk.red('\n⚠ No VINs found in input_vins folder CSV files.'));
        console.log(chalk.gray('Please place a CSV file with VINs in /input_vins/'));
        await pause();
        return;
    }

    console.log(chalk.cyan(`\n[Segregation] Found ${targetVins.size} target VINs.`));
    console.log(chalk.cyan(`[Segregation] Scanning ${selectedLog}...`));

    const fileName = path.basename(logFilePath, path.extname(logFilePath));
    const outputDir = path.join(logsDir, `${fileName}_segregated`);
    if (fs.existsSync(outputDir)) {
        fs.rmSync(outputDir, { recursive: true, force: true });
    }
    fs.mkdirSync(outputDir);

    // Prepare 5 output streams
    const outputFullLogPath = path.join(outputDir, `${fileName}_filtered.log`);
    const outputFullCsvPath = path.join(outputDir, `${fileName}_filtered.csv`);
    const outputLatestLogPath = path.join(outputDir, `${fileName}_latest.log`);
    const outputLatestCsvPath = path.join(outputDir, `${fileName}_latest.csv`);
    const outputGeotaggedCsvPath = path.join(outputDir, `${fileName}_geotagged.csv`);

    const fullLogStream = fs.createWriteStream(outputFullLogPath);
    const fullCsvStream = fs.createWriteStream(outputFullCsvPath);
    const geotaggedCsvStream = fs.createWriteStream(outputGeotaggedCsvPath);

    const masterHeaders = [
        'vin', 'timestamp', 'readable_date', 'Type', 'event', 'journeyStatus',
        'latitude', 'longitude', 'odometer', 'fuelLevel', 'fuelConsumed',
        'distanceCovered', 'distanceToEmpty', 'avgSpeed', 'idlingTime',
        'tireStatus', 'rpmEvents', 'sentAt'
    ];
    fullCsvStream.write(masterHeaders.join(',') + '\n');
    geotaggedCsvStream.write(masterHeaders.join(',') + '\n');

    // Track latest data per VIN (in-memory for latest tracking)
    const latestDataPerVin = new Map(); // VIN -> { timestamp, rawLine, csvRow }

    const fileStream = fs.createReadStream(logFilePath);
    const rl = require('readline').createInterface({
        input: fileStream,
        crlfDelay: Infinity
    });

    let matchCount = 0;
    let geoCount = 0;
    let linesCount = 0;

    for await (const line of rl) {
        linesCount++;
        if (linesCount % 100000 === 0) {
            process.stdout.write(`\r   [Scanning] Processed ${linesCount.toLocaleString()} lines... Found ${matchCount} matches.`);
        }

        if (!line.trim()) continue;

        let jsonPart = line.trim();
        if (line.includes('Partition:')) {
            const match = line.match(/Partition:(\d+)\s+(.+)$/);
            if (match) jsonPart = match[2];
        } else if (line.includes('\t')) {
            jsonPart = line.split('\t')[1];
        } else if (line.includes('  {')) {
            jsonPart = line.substring(line.indexOf('{'));
        }

        if (jsonPart && jsonPart.startsWith('{')) {
            try {
                // Fast VIN check
                const vinMatch = jsonPart.match(/"(?:payload_body_)?vin"\s*:\s*"([^"]+)"/);
                const vin = vinMatch ? vinMatch[1] : null;

                if (vin && targetVins.has(vin)) {
                    // A. Write RAW line to FULL log
                    fullLogStream.write(line + '\n');

                    // B. Parse and write structured row to FULL csv
                    let data = JSON.parse(jsonPart);

                    // Normalize format (Echose → Hertz)
                    data = normalizeLogEntry(data);

                    const flattened = flattenObject(data);

                    const findVal = (baseName) => {
                        const lowerTarget = baseName.toLowerCase();
                        const foundKey = Object.keys(flattened).find(k => k.toLowerCase().endsWith(lowerTarget + '_value') || k.toLowerCase().endsWith(lowerTarget));
                        return foundKey ? flattened[foundKey] : '';
                    };

                    const timestamp = flattened['payload_body_startTimestamp'] || flattened['payload_body_sentAt'] || flattened['payload_sentAt'] || flattened['sentAt'] || '';

                    // Flexible Lat/Lng extraction
                    const lat = flattened['payload_body_location_coordinates_latitude'] ||
                        flattened['payload_body_location_latitude'] ||
                        flattened['payload_body_startLocation_latitude'] ||
                        flattened['payload_body_endLocation_latitude'] || '';
                    const lon = flattened['payload_body_location_coordinates_longitude'] ||
                        flattened['payload_body_location_longitude'] ||
                        flattened['payload_body_startLocation_longitude'] ||
                        flattened['payload_body_endLocation_longitude'] || '';

                    const row = {
                        vin,
                        timestamp,
                        readable_date: (timestamp && !isNaN(timestamp)) ? new Date(Number(timestamp)).toLocaleString() : '',
                        Type: (flattened['event'] || '').includes('JOURNEY') ? 'JOURNEY' : 'STATUS',
                        event: flattened['event'] || '',
                        journeyStatus: flattened['payload_body_status'] || '',
                        latitude: lat,
                        longitude: lon,
                        odometer: findVal('odometer'),
                        fuelLevel: findVal('fuelLevel'),
                        fuelConsumed: findVal('fuelConsumed'),
                        distanceCovered: findVal('distanceCovered'),
                        distanceToEmpty: findVal('distanceToEmpty'),
                        avgSpeed: flattened['payload_body_averageSpeed_value'] || '',
                        idlingTime: flattened['payload_body_idlingTime_value'] || '',
                        tireStatus: Object.keys(flattened).some(k => k.includes('tire') && String(flattened[k]).includes('FLAT')) ? 'FLAT_TIRE' : 'OK',
                        rpmEvents: (Number(flattened['payload_body_driverPerformance_rpmExceeds3000'] || 0) + Number(flattened['payload_body_driverPerformance_rpmExceeds4000'] || 0)),
                        sentAt: flattened['sentAt'] || ''
                    };

                    const csvLine = masterHeaders.map(h => {
                        const val = String(row[h] || '').replace(/"/g, '""');
                        return val.includes(',') ? `"${val}"` : val;
                    }).join(',');
                    fullCsvStream.write(csvLine + '\n');

                    // NEW: Write to Geotagged CSV if coordinates are present
                    if (lat && lon) {
                        geotaggedCsvStream.write(csvLine + '\n');
                        geoCount++;
                    }

                    matchCount++;

                    // C. Track LATEST data per VIN
                    const currentTimestamp = Number(timestamp) || 0;
                    const existing = latestDataPerVin.get(vin);

                    if (!existing || currentTimestamp > existing.timestamp) {
                        latestDataPerVin.set(vin, {
                            timestamp: currentTimestamp,
                            rawLine: line,
                            csvRow: csvLine
                        });
                    }
                }
            } catch (e) { /* ignore parse error */ }
        }
    }

    fullLogStream.end();
    fullCsvStream.end();
    geotaggedCsvStream.end();

    // D. Write LATEST data to separate files (Sorted by Input order)
    const latestLogStream = fs.createWriteStream(outputLatestLogPath);
    const latestCsvStream = fs.createWriteStream(outputLatestCsvPath);

    latestCsvStream.write(masterHeaders.join(',') + '\n');

    // Iterate over original targetVinsArray to preserve input sequence
    for (const vin of targetVinsArray) {
        const data = latestDataPerVin.get(vin);
        if (data) {
            latestLogStream.write(data.rawLine + '\n');
            latestCsvStream.write(data.csvRow + '\n');
        }
    }

    latestLogStream.end();
    latestCsvStream.end();

    console.log(chalk.green(`\n\n✔ Data Segregation Complete!`));
    console.log(chalk.bold('\n📊 Full Data (All Matching Records):'));
    console.log(`   - LOG: ${outputFullLogPath}`);
    console.log(`   - CSV: ${outputFullCsvPath}`);
    console.log(`   - Total Matches: ${matchCount.toLocaleString()}`);

    console.log(chalk.bold('\n📍 Geotagged Data (Records with Location):'));
    console.log(`   - CSV: ${outputGeotaggedCsvPath}`);
    console.log(`   - Matches with Lat/Lng: ${geoCount.toLocaleString()}`);

    console.log(chalk.bold('\n🎯 Latest Data (Most Recent per VIN):'));
    console.log(`   - LOG: ${outputLatestLogPath}`);
    console.log(`   - CSV: ${outputLatestCsvPath}`);
    console.log(`   - Unique VINs: ${latestDataPerVin.size}`);

    await pause();
}

/**
 * 📅 Extract data for a specific date from log files
 */
async function handleDateFiltering() {
    const logsDir = path.join(process.cwd(), 'logs');
    if (!fs.existsSync(logsDir)) {
        console.log(chalk.red('No logs folder found.'));
        await pause();
        return;
    }

    const files = fs.readdirSync(logsDir).filter(f => f.endsWith('.log'));
    if (files.length === 0) {
        console.log(chalk.red('\nNo .log files found.'));
        await pause();
        return;
    }

    const { selectedLog, targetDate } = await inquirer.prompt([
        {
            type: 'list',
            name: 'selectedLog',
            message: 'Select log file:',
            choices: files
        },
        {
            type: 'input',
            name: 'targetDate',
            message: 'Enter date to extract (DD.MM.YYYY):',
            default: new Date().toLocaleDateString('en-GB').replace(/\//g, '.'),
            validate: (input) => /^\d{2}\.\d{2}\.\d{4}$/.test(input) || 'Invalid format! Use DD.MM.YYYY'
        }
    ]);

    const logFilePath = path.join(logsDir, selectedLog);
    const fileName = path.basename(logFilePath, path.extname(logFilePath));
    const outputDir = path.join(logsDir, `${fileName}_date_${targetDate.replace(/\./g, '-')}`);

    if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir);

    const outputLogPath = path.join(outputDir, `${fileName}_${targetDate}.log`);
    const outputCsvPath = path.join(outputDir, `${fileName}_${targetDate}.csv`);

    const logStream = fs.createWriteStream(outputLogPath);
    const csvStream = fs.createWriteStream(outputCsvPath);

    const headers = [
        'vin', 'timestamp', 'readable_date', 'Type', 'event', 'status',
        'latitude', 'longitude', 'odometer', 'fuel'
    ];
    csvStream.write(headers.join(',') + '\n');

    console.log(chalk.cyan(`\n[Date Filter] Extracting data for ${targetDate}...`));

    const fileStream = fs.createReadStream(logFilePath);
    const rl = require('readline').createInterface({ input: fileStream, crlfDelay: Infinity });

    let matchCount = 0;
    let linesCount = 0;

    for await (const line of rl) {
        linesCount++;
        if (linesCount % 100000 === 0) process.stdout.write(`\r   [Filter] Scanned ${linesCount.toLocaleString()} lines...`);

        let jsonPart = line.trim();
        if (line.includes('Partition:')) {
            jsonPart = line.split('\t')[1];
        } else if (line.includes('\t')) {
            jsonPart = line.split('\t')[1];
        }

        if (jsonPart && jsonPart.startsWith('{')) {
            try {
                const data = JSON.parse(jsonPart);
                const normalized = normalizeLogEntry(data);
                const flattened = flattenObject(normalized);

                const ts = flattened['payload_body_startTimestamp'] || flattened['payload_body_sentAt'] || flattened['payload_sentAt'] || flattened['sentAt'];
                if (ts) {
                    const dateObj = new Date(Number(ts));
                    const formattedDate = dateObj.toLocaleDateString('en-GB').replace(/\//g, '.');

                    if (formattedDate === targetDate) {
                        logStream.write(line + '\n');

                        const row = [
                            flattened['payload_body_vin'] || flattened['vin'] || '',
                            ts,
                            dateObj.toLocaleString(),
                            (flattened['event'] || '').includes('JOURNEY') ? 'JOURNEY' : 'STATUS',
                            flattened['event'] || '',
                            flattened['payload_body_status'] || '',
                            flattened['payload_body_location_coordinates_latitude'] || '',
                            flattened['payload_body_location_coordinates_longitude'] || '',
                            flattened['payload_body_odometer_value'] || '',
                            flattened['payload_body_fuelLevel'] || ''
                        ];
                        csvStream.write(row.map(v => String(v).replace(/,/g, '')).join(',') + '\n');
                        matchCount++;
                    }
                }
            } catch (e) { }
        }
    }

    logStream.end();
    csvStream.end();

    console.log(chalk.green(`\n\n✔ Extraction Complete!`));
    console.log(`   - Saved to folder: ${outputDir}`);
    console.log(`   - Records found: ${matchCount.toLocaleString()}`);

    await pause();
}

/**
 * 🧹📅 Date-Based Data Segregation
 * Combines VIN filtering and Date filtering
 */
async function handleDateBasedSegregation() {
    const logsDir = path.join(process.cwd(), 'logs');
    if (!fs.existsSync(logsDir)) {
        console.log(chalk.red('No logs folder found.'));
        await pause();
        return;
    }

    const files = fs.readdirSync(logsDir).filter(f => f.endsWith('.log'));
    if (files.length === 0) {
        console.log(chalk.red('\nNo .log files found.'));
        await pause();
        return;
    }

    const { selectedLog, targetDate } = await inquirer.prompt([
        {
            type: 'list',
            name: 'selectedLog',
            message: 'Select log file:',
            choices: files
        },
        {
            type: 'input',
            name: 'targetDate',
            message: 'Enter date to extract (DD.MM.YYYY):',
            default: new Date().toLocaleDateString('en-GB').replace(/\//g, '.'),
            validate: (input) => /^\d{2}\.\d{2}\.\d{4}$/.test(input) || 'Invalid format! Use DD.MM.YYYY'
        }
    ]);

    const logFilePath = path.join(logsDir, selectedLog);
    const targetVinsArray = await getTargetVinsFromInput();
    const targetVins = new Set(targetVinsArray);

    if (targetVins.size === 0) {
        console.log(chalk.red('\n⚠ No VINs found in input_vins folder.'));
        await pause();
        return;
    }

    const fileName = path.basename(logFilePath, path.extname(logFilePath));
    const outputDir = path.join(logsDir, `${fileName}_segregated_${targetDate.replace(/\./g, '-')}`);
    if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir);

    // Prepare 5 output streams
    const outputFullLogPath = path.join(outputDir, `${fileName}_filtered.log`);
    const outputFullCsvPath = path.join(outputDir, `${fileName}_filtered.csv`);
    const outputGeoCsvPath = path.join(outputDir, `${fileName}_geotagged.csv`);
    const outputLatestLogPath = path.join(outputDir, `${fileName}_latest.log`);
    const outputLatestCsvPath = path.join(outputDir, `${fileName}_latest.csv`);

    const fullLogStream = fs.createWriteStream(outputFullLogPath);
    const fullCsvStream = fs.createWriteStream(outputFullCsvPath);
    const geoCsvStream = fs.createWriteStream(outputGeoCsvPath);

    const masterHeaders = [
        'vin', 'timestamp', 'readable_date', 'Type', 'event', 'journeyStatus',
        'latitude', 'longitude', 'odometer', 'fuelLevel', 'fuelConsumed',
        'distanceCovered', 'distanceToEmpty', 'avgSpeed', 'idlingTime',
        'tireStatus', 'rpmEvents', 'sentAt'
    ];
    fullCsvStream.write(masterHeaders.join(',') + '\n');
    geoCsvStream.write(masterHeaders.join(',') + '\n');

    const latestDataPerVin = new Map();

    console.log(chalk.cyan(`\n[Date Segregation] Extracting data for ${targetVins.size} VINs on ${targetDate}...`));

    const fileStream = fs.createReadStream(logFilePath);
    const rl = require('readline').createInterface({ input: fileStream, crlfDelay: Infinity });

    let matchCount = 0;
    let geoCount = 0;
    let linesCount = 0;

    for await (const line of rl) {
        linesCount++;
        if (linesCount % 100000 === 0) process.stdout.write(`\r   [Scanning] Processed ${linesCount.toLocaleString()} lines... Matches: ${matchCount}`);

        if (!line.trim()) continue;

        let jsonPart = line.trim();
        if (line.includes('Partition:')) {
            const match = line.match(/Partition:(\d+)\s+(.+)$/);
            if (match) jsonPart = match[2];
        } else if (line.includes('\t')) {
            jsonPart = line.split('\t')[1];
        } else if (line.includes('  {')) {
            jsonPart = line.substring(line.indexOf('{'));
        }

        if (jsonPart && jsonPart.startsWith('{')) {
            try {
                const vinMatch = jsonPart.match(/"(?:payload_body_)?vin"\s*:\s*"([^"]+)"/);
                const vin = vinMatch ? vinMatch[1] : null;

                if (vin && targetVins.has(vin)) {
                    let data = JSON.parse(jsonPart);
                    data = normalizeLogEntry(data);
                    const flattened = flattenObject(data);

                    const ts = flattened['payload_body_startTimestamp'] || flattened['payload_body_sentAt'] || flattened['payload_sentAt'] || flattened['sentAt'];
                    if (ts) {
                        const dateObj = new Date(Number(ts));
                        const formattedDate = dateObj.toLocaleDateString('en-GB').replace(/\//g, '.');

                        if (formattedDate === targetDate) {
                            const findVal = (baseName) => {
                                const lowerTarget = baseName.toLowerCase();
                                const foundKey = Object.keys(flattened).find(k => k.toLowerCase().endsWith(lowerTarget + '_value') || k.toLowerCase().endsWith(lowerTarget));
                                return foundKey ? flattened[foundKey] : '';
                            };

                            const lat = flattened['payload_body_location_coordinates_latitude'] || flattened['payload_body_location_latitude'] || flattened['payload_body_startLocation_latitude'] || flattened['payload_body_endLocation_latitude'] || '';
                            const lon = flattened['payload_body_location_coordinates_longitude'] || flattened['payload_body_location_longitude'] || flattened['payload_body_startLocation_longitude'] || flattened['payload_body_endLocation_longitude'] || '';

                            const row = {
                                vin,
                                timestamp: ts,
                                readable_date: dateObj.toLocaleString(),
                                Type: (flattened['event'] || '').includes('JOURNEY') ? 'JOURNEY' : 'STATUS',
                                event: flattened['event'] || '',
                                journeyStatus: flattened['payload_body_status'] || '',
                                latitude: lat,
                                longitude: lon,
                                odometer: findVal('odometer'),
                                fuelLevel: findVal('fuelLevel'),
                                fuelConsumed: findVal('fuelConsumed'),
                                distanceCovered: findVal('distanceCovered'),
                                distanceToEmpty: findVal('distanceToEmpty'),
                                avgSpeed: flattened['payload_body_averageSpeed_value'] || '',
                                idlingTime: flattened['payload_body_idlingTime_value'] || '',
                                tireStatus: Object.keys(flattened).some(k => k.includes('tire') && String(flattened[k]).includes('FLAT')) ? 'FLAT_TIRE' : 'OK',
                                rpmEvents: (Number(flattened['payload_body_driverPerformance_rpmExceeds3000'] || 0) + Number(flattened['payload_body_driverPerformance_rpmExceeds4000'] || 0)),
                                sentAt: flattened['sentAt'] || ''
                            };

                            const csvLine = masterHeaders.map(h => {
                                const val = String(row[h] || '').replace(/"/g, '""');
                                return val.includes(',') ? `"${val}"` : val;
                            }).join(',');

                            fullLogStream.write(line + '\n');
                            fullCsvStream.write(csvLine + '\n');
                            matchCount++;

                            if (lat && lon) {
                                geoCsvStream.write(csvLine + '\n');
                                geoCount++;
                            }

                            const currentTimestamp = Number(ts) || 0;
                            const existing = latestDataPerVin.get(vin);
                            if (!existing || currentTimestamp > existing.timestamp) {
                                latestDataPerVin.set(vin, {
                                    timestamp: currentTimestamp,
                                    rawLine: line,
                                    csvRow: csvLine
                                });
                            }
                        }
                    }
                }
            } catch (e) { }
        }
    }

    fullLogStream.end();
    fullCsvStream.end();
    geoCsvStream.end();

    const latestLogStream = fs.createWriteStream(outputLatestLogPath);
    const latestCsvStream = fs.createWriteStream(outputLatestCsvPath);
    latestCsvStream.write(masterHeaders.join(',') + '\n');

    for (const vin of targetVinsArray) {
        const data = latestDataPerVin.get(vin);
        if (data) {
            latestLogStream.write(data.rawLine + '\n');
            latestCsvStream.write(data.csvRow + '\n');
        }
    }
    latestLogStream.end();
    latestCsvStream.end();

    console.log(chalk.green(`\n\n✔ Date-Based Segregation Complete!`));
    console.log(`   - Output folder: ${outputDir}`);
    console.log(`   - Total matches on ${targetDate}: ${matchCount.toLocaleString()}`);
    console.log(`   - Unique VINs found: ${latestDataPerVin.size} / ${targetVins.size}`);

    await pause();
}

async function mainMenu() {
    while (true) {
        await displayBanner();

        // Step 1: Environment Selection
        const { environment } = await inquirer.prompt([
            {
                type: 'list',
                name: 'environment',
                message: '🌍 Select Environment:',
                choices: [
                    { name: '🚗 Hertz (Production)', value: 'hertz' },
                    { name: '🧪 Hertz Sandbox', value: 'hertz_sandbox' },
                    { name: '🔮 Echose (EHI)', value: 'echose' },
                    new inquirer.Separator(),
                    { name: '❌ Exit', value: 'exit' }
                ]
            }
        ]);

        if (environment === 'exit') {
            console.log(chalk.cyan('\nGoodbye, Md Danish Qureshi! Have a great day!'));
            process.exit(0);
        }

        // Display environment-specific note
        if (environment === 'echose') {
            console.log(chalk.yellow('\n⚠️  Note: Echose log structure may differ from Hertz.'));
            console.log(chalk.gray('Parser will be optimized once Echose logs are analyzed.\n'));
        }

        // Step 2: Action Selection
        const envName = environment === 'hertz' ? 'Hertz Production' :
            environment === 'hertz_sandbox' ? 'Hertz Sandbox' : 'Echose (EHI)';

        const { action } = await inquirer.prompt([
            {
                type: 'list',
                name: 'action',
                message: `Choose an action for ${envName}:`,
                choices: [
                    { name: '📂 Analyze Local Files (Full Report)', value: 'local' },
                    { name: '🧹 Data Segregation (Log + CSV for Target VINs)', value: 'segregate' },
                    { name: '🧹📅 Date-Based Segregation (Target VINs + Specific Date)', value: 'date_segregation' },
                    { name: '📅 Filter Log by Date (Specific Day Extraction)', value: 'date_filter' },
                    { name: '🌐 Consume Kafka & Download', value: 'server' },
                    { name: '📥 Direct Download (Existing Logs)', value: 'direct_download' },
                    new inquirer.Separator(),
                    { name: '⬅️  Back to Environment Selection', value: 'back' }
                ]
            }
        ]);

        if (action === 'back') {
            continue; // Return to environment selection
        }

        // Execute the selected action
        if (action === 'local') {
            await handleLocalFile();
        } else if (action === 'segregate') {
            await handleDataSegregation();
        } else if (action === 'date_segregation') {
            await handleDateBasedSegregation();
        } else if (action === 'date_filter') {
            await handleDateFiltering();
        } else if (action === 'server') {
            await handleServerDownload(false, environment); // Pass environment
        } else if (action === 'direct_download') {
            await handleServerDownload(true, environment);  // Pass environment
        }
    }
}

mainMenu().catch(err => {
    console.error(chalk.red('An error occurred:'), err);
});
