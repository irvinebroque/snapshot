/**
 * AWS Signature V4 presigned URL generation for R2
 * Zero external dependencies - uses Web Crypto API
 */

const DEFAULT_URL_EXPIRY = 900; // 15 minutes
const R2_REGION = 'auto';
const S3_SERVICE = 's3';
const AWS4_ALGORITHM = 'AWS4-HMAC-SHA256';
const UNSIGNED_PAYLOAD = 'UNSIGNED-PAYLOAD';

export interface R2CredentialConfig {
  accountId: string;
  bucketName: string;
  accessKeyId: string;
  secretAccessKey: string;
  urlExpiry?: number;
}

export async function generatePresignedPutUrl(
  config: R2CredentialConfig,
  key: string
): Promise<string> {
  return generatePresignedUrl(config, key, 'PUT');
}

export async function generatePresignedGetUrl(
  config: R2CredentialConfig,
  key: string
): Promise<string> {
  return generatePresignedUrl(config, key, 'GET');
}

async function generatePresignedUrl(
  config: R2CredentialConfig,
  key: string,
  method: 'GET' | 'PUT'
): Promise<string> {
  const { accountId, bucketName, accessKeyId, secretAccessKey, urlExpiry } = config;
  const expirySeconds = urlExpiry ?? DEFAULT_URL_EXPIRY;

  const endpoint = `https://${accountId}.r2.cloudflarestorage.com`;
  const host = `${accountId}.r2.cloudflarestorage.com`;

  const normalizedKey = key.startsWith('/') ? key.slice(1) : key;
  const encodedKey = normalizedKey.split('/').map(encodeURIComponent).join('/');

  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = now.toISOString().slice(0, 10).replace(/-/g, '');

  const credentialScope = `${dateStamp}/${R2_REGION}/${S3_SERVICE}/aws4_request`;
  const credential = `${accessKeyId}/${credentialScope}`;

  const canonicalUri = `/${bucketName}/${encodedKey}`;
  const signedHeaders = 'host';

  const queryParams = new Map<string, string>([
    ['X-Amz-Algorithm', AWS4_ALGORITHM],
    ['X-Amz-Credential', credential],
    ['X-Amz-Date', amzDate],
    ['X-Amz-Expires', expirySeconds.toString()],
    ['X-Amz-SignedHeaders', signedHeaders],
  ]);

  const canonicalQueryString = Array.from(queryParams.keys())
    .sort()
    .map((k) => `${encodeURIComponent(k)}=${encodeURIComponent(queryParams.get(k)!)}`)
    .join('&');

  const canonicalRequest = [
    method,
    canonicalUri,
    canonicalQueryString,
    `host:${host}\n`,
    signedHeaders,
    UNSIGNED_PAYLOAD,
  ].join('\n');

  const canonicalRequestHash = await sha256Hex(canonicalRequest);

  const stringToSign = [
    AWS4_ALGORITHM,
    amzDate,
    credentialScope,
    canonicalRequestHash,
  ].join('\n');

  const signingKey = await deriveSigningKey(secretAccessKey, dateStamp, R2_REGION, S3_SERVICE);
  const signature = await hmacSha256Hex(signingKey, stringToSign);

  return `${endpoint}${canonicalUri}?${canonicalQueryString}&X-Amz-Signature=${signature}`;
}

async function deriveSigningKey(
  secret: string,
  dateStamp: string,
  region: string,
  service: string
): Promise<ArrayBuffer> {
  const enc = new TextEncoder();
  const kDate = await hmacSha256(enc.encode(`AWS4${secret}`), enc.encode(dateStamp));
  const kRegion = await hmacSha256(kDate, enc.encode(region));
  const kService = await hmacSha256(kRegion, enc.encode(service));
  return hmacSha256(kService, enc.encode('aws4_request'));
}

async function hmacSha256(key: ArrayBuffer | Uint8Array, data: Uint8Array): Promise<ArrayBuffer> {
  const cryptoKey = await crypto.subtle.importKey(
    'raw',
    key,
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign']
  );
  return crypto.subtle.sign('HMAC', cryptoKey, data);
}

async function hmacSha256Hex(key: ArrayBuffer, data: string): Promise<string> {
  const result = await hmacSha256(key, new TextEncoder().encode(data));
  return arrayBufferToHex(result);
}

async function sha256Hex(data: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(data));
  return arrayBufferToHex(hash);
}

function arrayBufferToHex(buffer: ArrayBuffer): string {
  return Array.from(new Uint8Array(buffer))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}
