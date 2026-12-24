// حماية التطبيق باسم مستخدم وكلمة سر
if (!process.env.APP_PASSWORD) {
  console.error("APP_PASSWORD is missing");
  process.exit(1);
}

function requireLogin(req, res, next) {
  const encoded = (req.headers.authorization || "").replace(/^Basic /, "");
  const [user, ...rest] = Buffer.from(encoded, "base64").toString().split(":");
  if (user === "admin" && rest.join(":") === process.env.APP_PASSWORD)
    return next();
  res.set("WWW-Authenticate", 'Basic realm="Spark App"');
  res.status(401).send("Login required");
}

module.exports = requireLogin;
