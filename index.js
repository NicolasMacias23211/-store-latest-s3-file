import { S3Client, ListObjectsV2Command, GetObjectCommand } from "@aws-sdk/client-s3";
import { DynamoDBClient, PutItemCommand } from "@aws-sdk/client-dynamodb";
import { randomUUID } from "crypto";

const s3 = new S3Client({ region: process.env.AWS_REGION });
const dynamo = new DynamoDBClient({ region: process.env.AWS_REGION });

const BUCKET_NAME = process.env.BUCKET_NAME;
const TABLE_NAME = process.env.TABLE_NAME;

const streamToString = async (stream) => {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf-8");
};

export const handler = async () => {
  try {
    const list = await s3.send(new ListObjectsV2Command({ Bucket: BUCKET_NAME }));

    if (!list.Contents || list.Contents.length === 0) {
      return { statusCode: 404, body: "No se encontraron archivos en el bucket" };
    }

    const latestFile = list.Contents.reduce((prev, current) =>
      prev.LastModified > current.LastModified ? prev : current
    );

    const file = await s3.send(
      new GetObjectCommand({ Bucket: BUCKET_NAME, Key: latestFile.Key })
    );

    const fileContent = await streamToString(file.Body);
    let jsonData;

    try {
      jsonData = JSON.parse(fileContent);
    } catch (parseErr) {
      throw new Error(`Error al parsear JSON: ${parseErr.message}`);
    }

    console.log("Contenido JSON parseado:", jsonData);

    let records = [];
    if (Array.isArray(jsonData)) {
      records = jsonData;
    } else if (typeof jsonData === "object") {
      records = [jsonData];
    } else {
      throw new Error("Formato de JSON no soportado");
    }

    for (const obj of records) {
      await dynamo.send(
        new PutItemCommand({
          TableName: TABLE_NAME,
          Item: {
            id: { S: obj.id || randomUUID() },
            rawData: { S: JSON.stringify(obj) }
          }
        })
      );
    }

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Datos del JSON guardados en DynamoDB",
        file: latestFile.Key,
        records: records.length
      })
    };
  } catch (err) {
    console.error("Error:", err);
    return { statusCode: 500, body: JSON.stringify({ error: err.message }) };
  }
};
