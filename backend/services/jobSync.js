// مزامنة حالة المهمة من Glue إلى السجل في DynamoDB
const { GetJobRunCommand } = require("@aws-sdk/client-glue");
const { UpdateCommand } = require("@aws-sdk/lib-dynamodb");
const { glue, ddb } = require("../aws");
const { TABLE } = require("../config");

const STATUS_MAP = {
  STARTING: "RUNNING",
  RUNNING: "RUNNING",
  STOPPING: "RUNNING",
  WAITING: "QUEUED",
  SUCCEEDED: "COMPLETED",
  FAILED: "FAILED",
  ERROR: "FAILED",
  TIMEOUT: "FAILED",
  STOPPED: "FAILED",
};

// مزامنة حالة Job من Glue وتحديث السجل (إلا إذا كانت نهائية)
async function syncJob(item) {
  if (item.status === "COMPLETED" || item.status === "FAILED") return item;
  const r = await glue.send(
    new GetJobRunCommand({
      JobName: item.jobName || "analyze-job", // السجلات القديمة بدون jobName
      RunId: item.glueRunId,
    }),
  );
  const jr = r.JobRun;
  item.status = STATUS_MAP[jr.JobRunState] || "RUNNING";
  item.glueState = jr.JobRunState;
  item.executionSeconds = jr.ExecutionTime ?? null;
  item.errorMessage = jr.ErrorMessage || null;
  item.completedAt = jr.CompletedOn ? jr.CompletedOn.toISOString() : null;
  await ddb.send(
    new UpdateCommand({
      TableName: TABLE,
      Key: { jobId: item.jobId },
      UpdateExpression:
        "SET #s=:s, glueState=:g, executionSeconds=:e, errorMessage=:m, completedAt=:c",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: {
        ":s": item.status,
        ":g": item.glueState,
        ":e": item.executionSeconds,
        ":m": item.errorMessage,
        ":c": item.completedAt,
      },
    }),
  );
  return item;
}

module.exports = { syncJob };
