import { ConfigService, S3 } from '@config/env.config';
import { Logger } from '@config/logger.config';
import { BadRequestException } from '@exceptions';
import * as MinIo from 'minio';
import { join } from 'path';
import { Readable, Transform } from 'stream';

const logger = new Logger('S3 Service');

const BUCKET = new ConfigService().get<S3>('S3');

interface Metadata extends MinIo.ItemBucketMetadata {
  'Content-Type': string;
}

// Without a fixed key the client signs with the role of the ECS task. minio 8.0.6 has a provider for roles, but it
// does not understand the answer of ECS: it requires a `Code` that ECS does not send and reads `AccessKeyID`.
const TASK_ROLE_URI =
  !BUCKET?.ACCESS_KEY && !BUCKET?.SECRET_KEY ? process.env.AWS_CONTAINER_CREDENTIALS_RELATIVE_URI : undefined;

const taskRole = (() => {
  let current: { accessKey: string; secretKey: string; sessionToken: string; expiresAt: number };
  let failure: Error;
  let nextLoad = 0;
  let loading: Promise<void>;

  const isValid = () => current?.expiresAt > Date.now();

  const load = async () => {
    try {
      const response = await fetch(`http://169.254.170.2${TASK_ROLE_URI}`, { signal: AbortSignal.timeout(2000) });
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }
      const answer: any = await response.json();
      const expiresAt = Date.parse(answer.Expiration);
      if (!answer.AccessKeyId || !answer.SecretAccessKey || !answer.Token || !(expiresAt > Date.now())) {
        throw new Error('the answer has no valid credentials');
      }
      current = {
        accessKey: answer.AccessKeyId,
        secretKey: answer.SecretAccessKey,
        sessionToken: answer.Token,
        expiresAt,
      };
      failure = undefined;
    } catch (error) {
      if (!failure) {
        logger.warn(`S3: could not read the credentials of the task role: ${error?.message}`);
      }
      failure = error;
    }
    // A signed URL dies with the credentials that signed it, so always sign with the newest ones ECS has.
    // A failure keeps the current ones while they are valid.
    const left = (current?.expiresAt ?? 0) - Date.now();
    nextLoad = Date.now() + Math.min(60_000, Math.max(5_000, left));
  };

  return {
    getCredentials: async () => {
      if (loading || Date.now() >= nextLoad) {
        loading ??= load().finally(() => (loading = undefined));
        await loading;
      }
      if (!isValid()) {
        throw new Error(`no valid credentials of the task role: ${failure?.message}`);
      }
      const { accessKey, secretKey, sessionToken } = current;
      return {
        getAccessKey: () => accessKey,
        getSecretKey: () => secretKey,
        getSessionToken: () => sessionToken,
      };
    },
  };
})();

const minioClient = (() => {
  if (BUCKET?.ENABLE) {
    return new MinIo.Client({
      endPoint: BUCKET.ENDPOINT,
      port: BUCKET.PORT,
      useSSL: BUCKET.USE_SSL,
      accessKey: BUCKET.ACCESS_KEY,
      secretKey: BUCKET.SECRET_KEY,
      region: BUCKET.REGION,
      ...(TASK_ROLE_URI && {
        credentialsProvider: taskRole as any,
        // One PUT for any file: an upload in parts lists the whole bucket, which the role cannot do.
        partSize: 5 * 1024 * 1024 * 1024,
      }),
    });
  }
})();

const bucketName = BUCKET.BUCKET_NAME;

const bucketExists = async () => {
  if (minioClient) {
    try {
      const list = await minioClient.listBuckets();
      return list.find((bucket) => bucket.name === bucketName);
    } catch {
      return false;
    }
  }
};

const setBucketPolicy = async () => {
  if (minioClient) {
    const policy = {
      Version: '2012-10-17',
      Statement: [
        {
          Effect: 'Allow',
          Principal: '*',
          Action: ['s3:GetObject'],
          Resource: [`arn:aws:s3:::${bucketName}/*`],
        },
      ],
    };
    await minioClient.setBucketPolicy(bucketName, JSON.stringify(policy));
  }
};

const createBucket = async () => {
  if (minioClient) {
    try {
      if (TASK_ROLE_URI) {
        // The role only reads and writes files: the bucket and its policy belong to who created them.
        await taskRole.getCredentials();
        logger.info(`S3 Bucket ${bucketName} - ON (task role)`);
        return true;
      }
      const exists = await bucketExists();
      if (!exists) {
        await minioClient.makeBucket(bucketName);
      }
      if (!BUCKET.SKIP_POLICY) {
        await setBucketPolicy();
      }
      logger.info(`S3 Bucket ${bucketName} - ON`);
      return true;
    } catch (error) {
      logger.error('S3 ERROR:');
      logger.error(error);
      return false;
    }
  }
};

createBucket();

const uploadFile = async (fileName: string, file: Buffer | Transform | Readable, size: number, metadata: Metadata) => {
  if (minioClient) {
    const objectName = join('evolution-api', fileName);
    try {
      metadata['custom-header-application'] = 'evolution-api';
      return await minioClient.putObject(bucketName, objectName, file, size, metadata);
    } catch (error) {
      logger.error(error);
      return error;
    }
  }
};

const getObjectUrl = async (fileName: string, expiry?: number) => {
  if (minioClient) {
    try {
      const objectName = join('evolution-api', fileName);
      if (expiry) {
        return await minioClient.presignedGetObject(bucketName, objectName, expiry);
      }
      return await minioClient.presignedGetObject(bucketName, objectName);
    } catch (error) {
      throw new BadRequestException(error?.message);
    }
  }
};

const uploadTempFile = async (
  folder: string,
  fileName: string,
  file: Buffer | Transform | Readable,
  size: number,
  metadata: Metadata,
) => {
  if (minioClient) {
    const objectName = join(folder, fileName);
    try {
      metadata['custom-header-application'] = 'evolution-api';
      return await minioClient.putObject(bucketName, objectName, file, size, metadata);
    } catch (error) {
      logger.error(error);
      return error;
    }
  }
};

const deleteFile = async (folder: string, fileName: string) => {
  if (minioClient) {
    const objectName = join(folder, fileName);
    try {
      return await minioClient.removeObject(bucketName, objectName);
    } catch (error) {
      logger.error(error);
      return error;
    }
  }
};

export { BUCKET, deleteFile, getObjectUrl, uploadFile, uploadTempFile };
