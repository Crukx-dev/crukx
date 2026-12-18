// A gateway in its own process, so a test can SIGKILL it mid-step.
import { createGateway } from "../../dist/gateway.js";

const gateway = createGateway({ dbPath: process.argv[2] });
const { port } = await gateway.listen(0);
console.log(port);
