#!/usr/bin/env bun

// Optimized for Bun runtime:
// - Uses Bun.YAML.parse() instead of external js-yaml dependency
// - Uses Bun.write() for efficient file downloads with Response objects
// - Uses Bun.file() for file operations where appropriate
// - Maintains Node.js compatibility for streaming operations

import { createGunzip } from "zlib";
import { pipeline } from "stream/promises";
import { Transform, Writable } from "stream";
import { EventEmitter } from "events";
import {
  existsSync,
  createWriteStream,
  statSync,
  unlinkSync,
  mkdirSync,
} from "fs";
import { basename, join } from "path";

interface RawBlock {
  inetnum: string | null;
  netname: string | null;
  description: string | null;
  country: string | null;
  maintainedBy: string | null;
  created: string | null;
  lastModified: string | null;
}

interface ProcessedBlock {
  ip_version: string;
  ipv4_start: string | null;
  ipv4_end: string | null;
  ipv6: string | null;
  inetnum: string;
  netname: string;
  country: string;
  maintained_by: string;
  description: string;
  created: string;
  last_modified: string;
}

interface SourceConfig {
  name: string;
  url: string;
  filename: string;
  description?: string;
}

interface YamlConfig {
  sources: SourceConfig[];
  processing_order?: string[];
  defaults?: {
    data_directory?: string;
    retry_attempts?: number;
    timeout_seconds?: number;
  };
}

interface CliOptions {
  download: boolean;
  output?: string;
  dataDir: string;
  help: boolean;
  strict: boolean;
  continue: boolean;
  config?: string;
}

const DEFAULT_SOURCES: SourceConfig[] = [
  {
    name: "AFRINIC Database",
    url: "https://ftp.afrinic.net/pub/dbase/afrinic.db.gz",
    filename: "afrinic.db.gz",
  },
  {
    name: "APNIC IPv4 Database",
    url: "https://ftp.apnic.net/pub/apnic/whois/apnic.db.inetnum.gz",
    filename: "apnic.db.inetnum.gz",
  },
  {
    name: "APNIC IPv6 Database",
    url: "https://ftp.apnic.net/pub/apnic/whois/apnic.db.inet6num.gz",
    filename: "apnic.db.inet6num.gz",
  },
  {
    name: "ARIN Database",
    url: "https://ftp.arin.net/pub/rr/arin.db",
    filename: "arin.db",
  },
  {
    name: "LACNIC Extended Database",
    url: "https://ftp.lacnic.net/pub/stats/lacnic/delegated-lacnic-extended-latest",
    filename: "delegated-lacnic-extended-latest",
  },
  {
    name: "RIPE IPv4 Database",
    url: "https://ftp.ripe.net/ripe/dbase/split/ripe.db.inetnum.gz",
    filename: "ripe.db.inetnum.gz",
  },
  {
    name: "RIPE IPv6 Database",
    url: "https://ftp.ripe.net/ripe/dbase/split/ripe.db.inet6num.gz",
    filename: "ripe.db.inet6num.gz",
  },
];

function parseArgs(): CliOptions {
  const args = process.argv.slice(2);
  const options: CliOptions = {
    download: false,
    dataDir: "data",
    help: false,
    strict: false,
    continue: false,
  };

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    switch (arg) {
      case "--download":
      case "-d":
        options.download = true;
        break;
      case "--output":
      case "-o":
        options.output = args[++i];
        break;
      case "--data-dir":
        options.dataDir = args[++i];
        break;
      case "--config":
        options.config = args[++i];
        break;
      case "--help":
      case "-h":
        options.help = true;
        break;
      case "--strict":
        options.strict = true;
        break;
      case "--continue":
      case "-c":
        options.continue = true;
        break;
      default:
        if (arg.startsWith("-")) {
          console.error(`Unknown option: ${arg}`);
          process.exit(1);
        }
    }
  }

  return options;
}

function printHelp() {
  console.log(`
RIPE Database CSV Generator

Usage: bun create_csv.ts [options]

Options:
  -d, --download              Download RIR database files before processing
  -o, --output <file>         Output to file instead of stdout
  --data-dir <dir>            Data directory (default: data)
  --config <file>             YAML configuration file (default: sources.yaml)
  --continue                  Skip files that already exist and haven't changed in size
  --strict                    Strict mode: fail on missing files or download errors
  -h, --help                  Show this help

Examples:
  bun create_csv.ts                                   # Process existing files, skip missing (default)
  bun create_csv.ts -d -o ripe_blocks.csv             # Download (overwrite) and save to file
  bun create_csv.ts -d -c                             # Download only missing/changed files
  bun create_csv.ts --download --strict               # Download with strict error checking
  bun create_csv.ts --config custom-sources.yaml -d   # Use custom configuration file
`);
}

async function downloadFile(
  url: string,
  filepath: string,
  continueFlag: boolean = false,
): Promise<void> {
  // Check if file exists and we're in continue mode
  if (continueFlag && existsSync(filepath)) {
    try {
      // Get remote file size
      const headResponse = await fetch(url, { method: "HEAD" });
      if (headResponse.ok) {
        const remoteSize = headResponse.headers.get("content-length");
        const localSize = statSync(filepath).size;

        if (remoteSize && parseInt(remoteSize) === localSize) {
          console.error(
            `⏭ Skipping ${basename(filepath)} (already exists, same size)`,
          );
          return;
        } else {
          console.error(
            `📝 File ${basename(filepath)} exists but size differs, re-downloading`,
          );
        }
      }
    } catch (error) {
      // If HEAD request fails, continue with download
      console.error(
        `⚠ Could not check remote file size for ${url}, downloading anyway`,
      );
    }
  } else if (existsSync(filepath)) {
    // Default behavior: remove existing file and download fresh
    console.error(
      `🗑 Removing existing ${basename(filepath)} and downloading fresh`,
    );
    unlinkSync(filepath);
  }

  console.error(`📥 Downloading ${url}...`);

  try {
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}: ${response.statusText}`);
    }

    // Use Bun's streamlined file writing with Response object
    await Bun.write(filepath, response);

    console.error(`✓ Downloaded ${basename(filepath)}`);
  } catch (error) {
    console.error(`✗ Failed to download ${url}: ${error}`);
    // Don't throw error, just log and continue
    return;
  }
}

async function loadConfig(configPath?: string): Promise<YamlConfig> {
  const defaultConfigPath = join(process.cwd(), "sources.yaml");
  const configFile = configPath || defaultConfigPath;

  try {
    if (!existsSync(configFile)) {
      console.error(
        `⚠ Configuration file ${configFile} not found, using default sources`,
      );
      return { sources: DEFAULT_SOURCES };
    }

    const configFileObj = Bun.file(configFile);
    const configContent = await configFileObj.text();
    const config = Bun.YAML.parse(configContent) as YamlConfig;

    if (!config.sources || !Array.isArray(config.sources)) {
      throw new Error("Invalid configuration: 'sources' must be an array");
    }

    console.error(`✓ Loaded configuration from ${configFile}`);
    return config;
  } catch (error) {
    console.error(`✗ Error loading configuration from ${configFile}:`, error);
    console.error("Using default sources");
    return { sources: DEFAULT_SOURCES };
  }
}

async function downloadAll(
  sources: SourceConfig[],
  dataDir: string,
  continueFlag: boolean = false,
): Promise<void> {
  // Create data directory if it doesn't exist
  if (!existsSync(dataDir)) {
    mkdirSync(dataDir, { recursive: true });
  }

  const downloadPromises = sources.map(async (source) => {
    const filepath = join(dataDir, source.filename);
    try {
      console.error(`📁 ${source.name || source.filename}`);
      await downloadFile(source.url, filepath, continueFlag);
    } catch (error) {
      console.error(`Skipping ${source.filename} due to download failure`);
    }
  });

  await Promise.all(downloadPromises);
  console.error("🎉 All downloads completed");
}

function parseProperty(block: string, name: string): string | null {
  const regex = new RegExp(`^${name}:\\s*(.*)$`, "gm");
  const matches = Array.from(block.matchAll(regex));
  if (matches.length > 0) {
    return matches.map((m) => m[1]).join(" ");
  }
  return null;
}

function parsePropertyInetnum(block: string): string | null {
  // IPv4 range format
  const ipv4RangeMatch = block.match(
    /^inetnum:\s*((?:\d{1,3}\.){3}\d{1,3})\s*-\s*((?:\d{1,3}\.){3}\d{1,3})/m,
  );
  if (ipv4RangeMatch) {
    return `${ipv4RangeMatch[1]}-${ipv4RangeMatch[2]}`;
  }

  // IPv6 format - improved regex to ensure we get valid IPv6 addresses
  const ipv6Match = block.match(/^inet6num:\s*([0-9a-fA-F:]+(?:\/\d{1,3})?)/m);
  if (ipv6Match) {
    const addr = ipv6Match[1];
    // Basic validation - must contain at least one colon for IPv6
    if (addr.includes(":")) {
      return addr;
    }
  }

  // LACNIC IPv4 CIDR format
  const ipv4CidrMatch = block.match(
    /^inet4num:\s*((?:\d{1,3}\.){3}\d{1,3}\/\d{1,2})/m,
  );
  if (ipv4CidrMatch) {
    return ipv4CidrMatch[1];
  }

  return null;
}

function parseLacnicLine(line: string): RawBlock | null {
  const elements = line.split("|");
  if (elements.length < 7 || !line.startsWith("lacnic")) {
    return null;
  }

  let inetnum: string | null = null;

  if (elements[2] === "ipv4") {
    const prefixLength = Math.log2(4294967296 / parseInt(elements[4]));
    inetnum = `${elements[3]}/${Math.floor(prefixLength)}`;
  } else if (elements[2] === "ipv6") {
    inetnum = `${elements[3]}/${elements[4]}`;
  } else {
    return null;
  }

  return {
    inetnum,
    netname: null,
    description: elements[6] || null,
    country: elements[1].length > 1 ? elements[1] : null,
    maintainedBy: null,
    created: null,
    lastModified: elements[5] && elements[5] !== "*" ? elements[5] : null,
  };
}

function parseBlock(blockText: string): RawBlock | null {
  const inetnum = parsePropertyInetnum(blockText);
  if (!inetnum) return null;

  return {
    inetnum,
    netname: parseProperty(blockText, "netname"),
    description: parseProperty(blockText, "descr"),
    country: parseProperty(blockText, "country"),
    maintainedBy: parseProperty(blockText, "mnt-by"),
    created: parseProperty(blockText, "created"),
    lastModified: parseProperty(blockText, "last-modified"),
  };
}

function isValidIpv6Address(addr: string): boolean {
  // IPv6 addresses must contain at least one colon
  if (!addr.includes(":")) {
    return false;
  }

  // Basic validation - should have valid hex characters and colons
  if (!/^[0-9a-fA-F:]+$/.test(addr)) {
    return false;
  }

  // Should not have more than 7 colons (8 groups max)
  const colonCount = (addr.match(/:/g) || []).length;
  if (colonCount > 7) {
    return false;
  }

  return true;
}

function expandIpv6Address(addr: string): string | null {
  if (!addr || !addr.includes(":")) {
    return null;
  }

  // Handle :: expansion
  if (addr.includes("::")) {
    const parts = addr.split("::");
    const leftPart = parts[0] ? parts[0].split(":") : [];
    const rightPart = parts[1] ? parts[1].split(":") : [];

    const totalGroups = leftPart.length + rightPart.length;
    const missingGroups = 8 - totalGroups;

    if (missingGroups < 0) {
      return null; // Invalid address
    }

    const expandedGroups = [
      ...leftPart,
      ...Array(missingGroups).fill("0000"),
      ...rightPart,
    ];

    return expandedGroups.map((group) => group.padStart(4, "0")).join(":");
  } else {
    // No :: compression, just pad each group
    const groups = addr.split(":");
    if (groups.length !== 8) {
      // If we don't have 8 groups and no ::, pad with zeros at the end
      while (groups.length < 8) {
        groups.push("0000");
      }
    }
    return groups.map((group) => group.padStart(4, "0")).join(":");
  }
}

function normalizeIpv6Address(ipv6AddrRaw: string): string | null {
  if (!ipv6AddrRaw || ipv6AddrRaw === "") {
    return null;
  }

  // Basic validation first
  if (!isValidIpv6Address(ipv6AddrRaw)) {
    return null;
  }

  // Clean up the address by removing multiple consecutive colons
  let normalized = ipv6AddrRaw.replace(/::+/g, "::");

  // If the address ends with a single colon (not ::), remove it
  if (normalized.endsWith(":") && !normalized.endsWith("::")) {
    normalized = normalized.slice(0, -1);
  }

  // If the address starts with a single colon (not ::), remove it
  if (normalized.startsWith(":") && !normalized.startsWith("::")) {
    normalized = normalized.slice(1);
  }

  // Expand the IPv6 address to full form
  return expandIpv6Address(normalized);
}

function processRawBlock(rawBlock: RawBlock): ProcessedBlock | null {
  if (!rawBlock.inetnum) return null;

  const inetnum = rawBlock.inetnum.trim();

  // Better IPv6 detection - check if it contains colons (IPv6 indicator)
  const isIpv6 = inetnum.includes(":");
  const ipVersion = isIpv6 ? "ipv6" : "ipv4";

  let ipv4Start: string | null = null;
  let ipv4End: string | null = null;
  let ipv6: string | null = null;

  if (ipVersion === "ipv4") {
    if (inetnum.includes("-")) {
      // IPv4 range format
      const parts = inetnum.split("-");
      if (parts.length === 2) {
        ipv4Start = parts[0].trim();
        ipv4End = parts[1].trim();
      }
    } else if (inetnum.includes("/")) {
      // IPv4 CIDR format - convert to range (simplified)
      ipv4Start = inetnum.split("/")[0].trim();
      ipv4End = ipv4Start; // For CIDR, we'll use the same IP for both start and end
    }
  } else {
    // IPv6 processing
    let ipv6AddrRaw: string;
    let ipv6Prefix: string = "128"; // default prefix

    if (inetnum.includes("/")) {
      const parts = inetnum.split("/");
      ipv6AddrRaw = parts[0].trim();
      ipv6Prefix = parts[1].trim() || "128";
    } else {
      ipv6AddrRaw = inetnum.trim();
    }

    const normalizedAddr = normalizeIpv6Address(ipv6AddrRaw);
    if (normalizedAddr === null) {
      // Invalid IPv6 address, skip this block
      return null;
    }
    ipv6 = `${normalizedAddr}/${ipv6Prefix}`;
  }

  return {
    ip_version: ipVersion,
    ipv4_start: ipv4Start,
    ipv4_end: ipv4End,
    ipv6: ipv6,
    inetnum: inetnum,
    netname: rawBlock.netname || "",
    country: rawBlock.country || "",
    maintained_by: rawBlock.maintainedBy || "",
    description: rawBlock.description || "",
    created: rawBlock.created || "",
    last_modified: rawBlock.lastModified || "",
  };
}

function processedBlockToCsv(block: ProcessedBlock): string {
  const fields = [
    block.ip_version,
    block.ipv4_start || "",
    block.ipv4_end || "",
    block.ipv6 || "",
    block.inetnum,
    block.netname,
    block.country,
    block.maintained_by,
    block.description,
    block.created,
    block.last_modified,
  ];

  // Escape quotes and wrap in quotes if needed
  const escapedFields = fields.map((field) => {
    if (field.includes('"') || field.includes(",") || field.includes("\n")) {
      return `"${field.replace(/"/g, '""')}"`;
    }
    return field;
  });

  return escapedFields.join(",");
}

class BlockParser extends Transform {
  private currentBlock = "";
  private isLacnicFile: boolean;

  constructor(isLacnicFile = false) {
    super({ objectMode: true });
    this.isLacnicFile = isLacnicFile;
  }

  _transform(chunk: any, encoding: string, callback: Function) {
    const text = chunk.toString();

    if (this.isLacnicFile) {
      const lines = text.split("\n");
      for (const line of lines) {
        if (line.startsWith("lacnic")) {
          const rawBlock = parseLacnicLine(line);
          if (rawBlock) {
            const processedBlock = processRawBlock(rawBlock);
            if (processedBlock) {
              this.push(processedBlockToCsv(processedBlock) + "\n");
            }
          }
        }
      }
    } else {
      const lines = text.split("\n");

      for (const line of lines) {
        if (
          line.startsWith("%") ||
          line.startsWith("#") ||
          line.startsWith("remarks:") ||
          line.startsWith(" ")
        ) {
          continue;
        }

        if (line.trim() === "") {
          if (
            this.currentBlock.startsWith("inetnum:") ||
            this.currentBlock.startsWith("inet6num:")
          ) {
            const rawBlock = parseBlock(this.currentBlock);
            if (rawBlock) {
              const processedBlock = processRawBlock(rawBlock);
              if (processedBlock) {
                this.push(processedBlockToCsv(processedBlock) + "\n");
              }
            }
          }
          this.currentBlock = "";
        } else {
          this.currentBlock += line + "\n";
        }
      }
    }

    callback();
  }

  _flush(callback: Function) {
    if (
      this.currentBlock &&
      (this.currentBlock.startsWith("inetnum:") ||
        this.currentBlock.startsWith("inet6num:"))
    ) {
      const rawBlock = parseBlock(this.currentBlock);
      if (rawBlock) {
        const processedBlock = processRawBlock(rawBlock);
        if (processedBlock) {
          this.push(processedBlockToCsv(processedBlock) + "\n");
        }
      }
    }
    callback();
  }
}

async function processFile(
  filename: string,
  outputStream: NodeJS.WritableStream,
): Promise<void> {
  console.error(`Processing ${filename}...`);

  const isLacnicFile = filename.includes("lacnic");
  const isGzipped = filename.endsWith(".gz");

  try {
    const file = Bun.file(filename);
    const parser = new BlockParser(isLacnicFile);

    // Create a custom writable stream that writes to outputStream without ending it
    const proxyStream = new Writable({
      write(chunk, encoding, callback) {
        outputStream.write(chunk, encoding, callback);
      },
    });

    if (isGzipped) {
      const gunzip = createGunzip();
      const readStream = file.stream();
      await pipeline(readStream, gunzip, parser, proxyStream);
    } else {
      const readStream = file.stream();
      await pipeline(readStream, parser, proxyStream);
    }

    console.error(`✓ Finished processing ${filename}`);
  } catch (error) {
    console.error(`Error processing ${filename}:`, error);
    throw error;
  }
}

function getFileList(
  sources: SourceConfig[],
  dataDir: string,
  processingOrder?: string[],
): string[] {
  const filenames = sources.map((source) => source.filename);

  if (processingOrder && processingOrder.length > 0) {
    // Use processing order if specified
    const orderedFiles: string[] = [];
    const remainingFiles = [...filenames];

    // Add files in specified order
    for (const filename of processingOrder) {
      if (filenames.includes(filename)) {
        orderedFiles.push(join(dataDir, filename));
        const index = remainingFiles.indexOf(filename);
        if (index > -1) {
          remainingFiles.splice(index, 1);
        }
      }
    }

    // Add any remaining files not in processing order
    for (const filename of remainingFiles) {
      orderedFiles.push(join(dataDir, filename));
    }

    return orderedFiles;
  } else {
    // Default order
    return filenames.map((filename) => join(dataDir, filename));
  }
}

async function main() {
  const options = parseArgs();

  if (options.help) {
    printHelp();
    return;
  }

  // Load configuration
  const config = await loadConfig(options.config);

  // Use data directory from config defaults if not specified via CLI
  if (!process.argv.includes("--data-dir") && config.defaults?.data_directory) {
    options.dataDir = config.defaults.data_directory;
  }

  // Download files if requested
  if (options.download) {
    try {
      await downloadAll(config.sources, options.dataDir, options.continue);
    } catch (error) {
      console.error("Download failed:", error);
      process.exit(1);
    }
  }

  // Determine output stream
  const outputStream = options.output
    ? createWriteStream(options.output)
    : process.stdout;

  // Increase max listeners to prevent warning
  EventEmitter.setMaxListeners(20);

  // Write CSV header
  const header =
    "ip_version,ipv4_start,ipv4_end,ipv6,inetnum,netname,country,maintained_by,description,created,last_modified\n";
  outputStream.write(header);

  console.error("🚀 Starting CSV processing...");

  const fileList = getFileList(
    config.sources,
    options.dataDir,
    config.processing_order,
  );
  let processedCount = 0;
  let errorCount = 0;

  for (const filename of fileList) {
    if (existsSync(filename)) {
      try {
        await processFile(filename, outputStream);
        processedCount++;
      } catch (error) {
        console.error(`Failed to process ${filename}:`, error);
        errorCount++;
        if (!options.skipMissing) {
          process.exit(1);
        }
      }
    } else {
      console.error(`⚠ File ${filename} not found. Skipping...`);
      if (options.strict) {
        console.error("Strict mode: exiting due to missing file");
        process.exit(1);
      }
    }
  }

  // Close output stream if it's a file
  if (options.output) {
    (outputStream as NodeJS.WriteStream).end();
  }

  console.error(
    `🎉 Processing completed: ${processedCount} files processed, ${errorCount} errors`,
  );

  if (errorCount > 0 && options.strict) {
    process.exit(1);
  }
}

if (import.meta.main) {
  main().catch((error) => {
    console.error("Fatal error:", error);
    process.exit(1);
  });
}
