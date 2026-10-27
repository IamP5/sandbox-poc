# Sandbox environment

You work in an isolated sandbox with no internet. Packages come through an in-cluster mirror, which the environment already configures. Install, build, test and run apps the normal way.

## Toolchains

- Node 22 with npm and npx. Angular CLI 22 (`ng`).
- Java 25 (Temurin JDK) and Maven 3.9 (`mvn`). `./mvnw` works too.
- Playwright 1.64 with headless Chromium. `google-chrome` and `chromium` run it, and `CHROME_BIN` points at it.
- Python 3.13, git, curl, unzip and ripgrep.

## Packages

- `npm install`, `npx`, `ng new` and `ng add` fetch from npm through the mirror. Do not hand-write a project, a `package-lock.json` or a `node_modules` folder.
- `mvn` and `./mvnw` fetch Maven Central through the mirror, and so does the Maven Wrapper's own download.
- Gradle is not supported: its wrapper downloads from a host the sandbox cannot reach. Use Maven.
- Nothing else on the internet is reachable: no GitHub, no other registries, no CDNs. Do not retry a failed download from another host.

## Create an app

Angular, without prompts:

```sh
ng new my-app --defaults --skip-git
```

Spring Boot, from Spring Initializr through the mirror:

```sh
curl -fsS "$SPRING_INITIALIZR_URL/starter.zip?type=maven-project&javaVersion=25&groupId=com.example&artifactId=demo&dependencies=web,actuator" -o demo.zip
unzip -q demo.zip -d demo
```

## Build and test

- Angular: `ng build`, and `ng test --watch=false` for the unit tests once, headless.
- Spring Boot: `./mvnw -q test`, or `./mvnw -q package`.

## Run an app and look at it

A server you start in the foreground blocks you. Start it in the background with its output in a file, then wait until it answers:

```sh
ng serve --port 4200 > /tmp/ng.log 2>&1 &
for i in $(seq 120); do curl -fs http://localhost:4200 > /dev/null && break; sleep 1; done
```

Spring Boot listens on 8080: `./mvnw -q spring-boot:run > /tmp/app.log 2>&1 &`, then poll one of its URLs the same way, such as `/actuator/health` when the app has the actuator.

Read the log file when it does not come up. Stop the server with `pkill -f "ng serve"` when you are done.

To see the page, take a screenshot and open the image:

```sh
playwright screenshot --wait-for-timeout 2000 http://localhost:4200 /tmp/page.png
```

To click, type or read the DOM, write a Node script. `require('playwright')` resolves to the installed copy:

```js
const { chromium } = require('playwright');
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage();
  await page.goto('http://localhost:4200');
  console.log(await page.title());
  await browser.close();
})();
```

Use the installed `playwright`. Its browser is the only one in the sandbox, so a project that pins another Playwright version cannot download its own.
