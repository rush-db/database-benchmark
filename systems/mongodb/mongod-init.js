// One-shot setup: initiate the single-node replica set and create the user
// mongot syncs with (role searchCoordinator), as the Docker install guide
// describes. Idempotent, so a restarted stack starts the same way.
try {
  rs.status();
} catch (e) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongod:27017" }] });
}
for (let i = 0; i < 600 && !db.hello().isWritablePrimary; i++) sleep(100);
const admin = db.getSiblingDB("admin");
if (!admin.getUser("mongotUser")) {
  admin.createUser({ user: "mongotUser", pwd: "rbench-mongot-password", roles: ["searchCoordinator"] });
}
print("rs0 ready");
