/* Real-browser acceptance. Use only with the disposable p5_fixture server. */
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const [origin, fixturePath, executablePath, playwrightPath] = process.argv.slice(2);
const { chromium } = require(playwrightPath || "playwright-core");
const password = "p5-platform-test-only";
const { target } = JSON.parse(fs.readFileSync(fixturePath, "utf8"));
const definition = JSON.parse(fs.readFileSync(path.join(__dirname, "p5_template.json"), "utf8"));

function btn(page, name) {
  return page.getByRole("button", { name, exact: true });
}
function heading(page, name) {
  return page.getByRole("heading", { name, exact: typeof name === "string" });
}
function panel(page, name) {
  return page.locator("section").filter({ has: heading(page, name) });
}
async function login(browser, user) {
  const page = await browser.newPage({
    viewport: { width: 1250, height: 900 },
    ignoreHTTPSErrors: process.env.P5_ACCEPT_TEST_CERT === "1",
  });
  page.setDefaultTimeout(15000);
  page.on("pageerror", error => console.error("Browser error:", error.message));
  page.on("response", response => {
    if (response.status() >= 400) console.error("HTTP", response.status(), new URL(response.url()).pathname);
  });
  await page.goto(origin);
  await heading(page, "登录").waitFor();
  await page.getByLabel("用户名").fill(user);
  await page.getByLabel("密码", { exact: true }).fill(password);
  await btn(page, "登录").click();
  await heading(page, "实验环境").waitFor();
  if (new URL(origin).protocol === "https:") {
    const cookies = await page.context().cookies(origin);
    assert(cookies.some(cookie => cookie.name === "lab_session" && cookie.secure &&
      cookie.httpOnly && cookie.sameSite === "Strict"));
  }
  return page;
}
function terminalFrames(page) {
  const frames = [];
  page.on("websocket", socket => {
    if (socket.url().includes("/realtime/sessions/")) {
      socket.on("framereceived", ({ payload }) => frames.push(JSON.parse(payload)));
    }
  });
  return frames;
}
async function echoed(frames, expected) {
  const end = Date.now() + 12000;
  while (Date.now() < end) {
    const output = frames.filter(frame => frame.type === "output").map(frame => frame.data).join("");
    if (output.includes(expected)) return;
    await new Promise(resolve => setTimeout(resolve, 80));
  }
  assert.fail("The expected test marker did not traverse the browser terminal.");
}
async function job(page) {
  await heading(page, "任务详情").waitFor();
  await page.locator("output").getByText("成功", { exact: true }).waitFor({ timeout: 15000 });
  await btn(page, "加载事件").click();
  await btn(page, "刷新事件").waitFor();
  await btn(page, "返回环境").click();
  await heading(page, "P5 browser environment").waitFor();
}

(async () => {
  const browser = await chromium.launch({ executablePath: executablePath || undefined, headless: true });
  try {
    const admin = await login(browser, "admin");
    await btn(admin, "账户与配额").click();
    await admin.getByRole("searchbox", { name: "搜索用户名" }).fill("teacher");
    await admin.locator("summary").getByText("teacher", { exact: true }).click();
    await btn(admin, "管理配额").click();
    await btn(admin, "保存配额").waitFor();
    await btn(admin, "管理配额").click();
    await btn(admin, "保存配额").waitFor({ state: "hidden" });
    await btn(admin, "管理配额").click();
    assert.equal(await btn(admin, "保存配额").count(), 1);
    await btn(admin, "插件实例").click();
    const upgrade = panel(admin, "upgrade-example · p5_fixture");
    await upgrade.getByText("不可用", { exact: true }).waitFor();
    admin.once("dialog", dialog => dialog.accept());
    await btn(upgrade, "为已加载插件发布配置").click();
    await upgrade.getByText("可用", { exact: true }).waitFor();
    async function instance(plugin, alias, data) {
      await admin.getByLabel("已加载插件").selectOption(plugin);
      await admin.getByLabel("实例别名").fill(alias);
      await admin.getByLabel("配置及凭据引用（JSON）").fill(JSON.stringify({ data, allowed_secret_refs: [] }));
      await btn(admin, "创建实例").click();
      await heading(admin, `${alias} · ${plugin}`).waitFor();
    }
    await instance("p5_fixture", "fixture", { terminal: target });
    await instance("ssh_terminal", "terminal", {});
    await btn(admin, "模板版本").click();
    await admin.getByLabel("模板定义（JSON）").fill(JSON.stringify(definition));
    await btn(admin, "保存草稿").click();
    await btn(admin, "发布版本").click();
    await heading(admin, /P5 loopback lab.*已发布/).waitFor();
    console.log("PASS admin plugin instances, template draft and publication");

    const teacher = await login(browser, "teacher");
    await btn(teacher, "课程与成员").click();
    await teacher.getByLabel("课程名称").fill("P5 course");
    await btn(teacher, "创建课程").click();
    await btn(teacher, "查看课程").click();
    await teacher.getByLabel("小组名称").fill("Echo Group");
    await btn(teacher, "创建小组").click();
    await btn(teacher, "删除小组").waitFor();
    await teacher.getByLabel("添加学生").selectOption({ label: "student" });
    await btn(teacher, "添加成员").click();
    await teacher.getByLabel("所属小组").selectOption({ label: "Echo Group" });
    await btn(teacher, "保存分组").click();
    await teacher.waitForFunction(() => [...document.querySelectorAll("select")].some(
      item => item.selectedOptions[0]?.text === "Echo Group"));
    await btn(teacher, "实验环境").click();
    await btn(teacher, "创建环境").click();
    await btn(teacher, "加载模板参数").click();
    await teacher.getByLabel("环境名称").waitFor();
    await teacher.getByRole("combobox", { name: "课程", exact: true }).dispatchEvent("change");
    assert.equal(await btn(teacher, "提交创建").count(), 0);
    await btn(teacher, "加载模板参数").click();
    await teacher.getByLabel("环境名称").fill("P5 browser environment");
    await teacher.getByLabel("测试端点").selectOption({ label: "Loopback echo" });
    await teacher.getByLabel("实验备注").fill("Browser verified");
    await btn(teacher, "提交创建").click();
    await job(teacher);
    await teacher.getByText("已就绪", { exact: true }).waitFor();
    await teacher.getByLabel("分配对象").selectOption({ label: "小组 · Echo Group" });
    await btn(teacher, "添加分配").click();
    await btn(teacher, "撤销分配").waitFor();
    console.log("PASS teacher course, group, selector, create Job, readiness and group assignment");

    const student = await login(browser, "student");
    assert.equal(await btn(student, "创建环境").count(), 0);
    await student.setViewportSize({ width: 390, height: 844 });
    await btn(student, "展开导航").click();
    await btn(student, "实验环境").click();
    const search = student.getByRole("searchbox", { name: "搜索环境或课程" });
    await search.fill("no-match");
    assert.equal(await btn(student, "查看环境").count(), 0);
    await search.fill("P5 course");
    await btn(student, "列表视图").click();
    await btn(student, "查看环境").click();
    await btn(student, "连接「实验终端」").waitFor();
    assert(await student.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await student.setViewportSize({ width: 1250, height: 900 });
    await student.getByText("未知", { exact: true }).waitFor();
    await student.getByText("探测状态", { exact: true }).click();
    await btn(student, "执行「探测状态」").click();
    await job(student);
    await student.getByText("在线", { exact: true }).waitFor();
    await student.getByText(/^观测时间 · \d/).waitFor();
    assert.equal(await btn(teacher, "运维").count(), 0);
    assert.equal(await btn(student, "运维").count(), 0);
    await student.getByText("触发待核对操作", { exact: true }).click();
    await btn(student, "执行「触发待核对操作」").click();
    await heading(student, "任务详情").waitFor();
    await student.locator("output").filter({ hasText: /^已阻断$/ }).waitFor();
    await btn(admin, "运维").click();
    await heading(admin, "控制面状态").waitFor();
    await admin.getByRole("table", { name: "执行池容量" }).waitFor();
    await btn(admin, "查看 P5 browser environment").click();
    await heading(admin, "关联 Operation").waitFor();
    await btn(admin, "查看证据详情").first().click();
    await admin.getByText(/固定目标.*指纹/).waitFor();
    await btn(admin, "记录已阅览摘要").click();
    await admin.getByText("记录核对 · 已保存核对记录", { exact: true }).waitFor();
    await admin.getByLabel("核对结论").selectOption("evidence_inconclusive");
    await btn(admin, "保存核对记录").click();
    await admin.locator("p").filter({ hasText: /^证据不足，仍需核对 ·/ }).waitFor();
    await btn(admin, "查询原调用").click();
    await admin.getByText("查询原调用 · 插件查询报告成功", { exact: true }).waitFor();
    await btn(student, "返回环境").click();
    await student.getByText("触发待核对操作", { exact: true }).click();
    await btn(student, "执行「触发待核对操作」").click();
    await heading(student, "任务详情").waitFor();
    await student.locator("output").filter({ hasText: /^已阻断$/ }).waitFor();
    await btn(admin, "返回运维").click();
    await btn(admin, "查看 P5 browser environment").click();
    await btn(admin, "查询原调用").click();
    await admin.getByText("查询原调用 · 当前授权或依赖无法完成处置", { exact: true }).waitFor();
    assert.equal(await btn(admin, "应用已保存结果").count(), 0);
    await btn(admin, "查看证据详情").first().click();
    await admin.getByText("插件报告 · succeeded", { exact: true }).waitFor();
    await btn(admin, "记录已阅览摘要").click();
    await admin.getByText("已阅览证据摘要", { exact: false }).first().waitFor();
    assert.equal(await btn(admin, "应用已保存结果").count(), 0);
    await btn(admin, "查看证据详情").first().click();
    await admin.getByLabel("外部核验来源").selectOption("independent_record");
    await admin.getByLabel("外部核验方法").selectOption("matched_execution");
    await admin.getByLabel("外部核验记录编号").fill("isolated-rehearsal-23");
    await admin.getByLabel("外部核验结论").selectOption("confirmed_succeeded");
    await btn(admin, "保存外部核验声明").click();
    await admin.getByText("记录核对 · 已保存外部核验声明", { exact: true }).waitFor();
    await btn(admin, "应用已保存结果").click();
    await admin.getByText("应用已保存结果 · 已应用成功结果", { exact: true }).waitFor();
    await btn(student, "返回环境").click();
    console.log("PASS administrator operational status, blocked Job review and recovery poll");
    const delivered = student.waitForResponse(response => response.url().includes("/credentials/"));
    await btn(student, "查看凭据 1").click();
    const credentialResponse = await delivered;
    assert.equal(credentialResponse.status(), 200);
    assert.equal(credentialResponse.headers()["cache-control"], "no-store");
    const credential = await credentialResponse.json();
    assert.equal(credential.value.length, 32);
    await panel(student, "环境凭据").locator("output").filter({ hasText: credential.value }).waitFor();
    await btn(student, "隐藏凭据").click();
    assert.equal(await panel(student, "环境凭据").locator("output").textContent(), "");
    console.log("PASS student resource action, freshness and independently authorized no-store credential");

    const studentFrames = terminalFrames(student);
    await btn(student, "连接「实验终端」").click();
    await student.getByText("当前可输入", { exact: true }).waitFor();
    await echoed(studentFrames, "Ready for lab input");
    await btn(student, "全屏终端").click();
    await btn(student, "退出全屏").click();
    await student.locator(".xterm textarea").focus();
    await student.keyboard.type("student-line");
    await echoed(studentFrames, "student-line");

    await btn(teacher, "刷新状态").click();
    const teacherFrames = terminalFrames(teacher);
    await btn(teacher, "旁观终端").click();
    await teacher.getByText("只读旁观", { exact: true }).waitFor();
    await echoed(teacherFrames, "student-line");
    await btn(teacher, "接管输入").click();
    await teacher.getByText("当前可输入", { exact: true }).waitFor();
    await student.getByText("只读旁观", { exact: true }).waitFor();
    await teacher.locator(".xterm textarea").focus();
    await teacher.keyboard.type("teacher-line");
    await echoed(studentFrames, "teacher-line");
    await btn(teacher, "释放控制权").click();
    await student.getByText("当前可输入", { exact: true }).waitFor();
    await teacher.getByText("只读旁观", { exact: true }).waitFor();
    console.log("PASS Chrome WebSocket and SSH PTY echo, observer, takeover and release");

    await btn(teacher, "返回环境").click();
    await btn(teacher, "撤销分配").click();
    await student.getByText(/平台连接已断开/).waitFor();
    await teacher.getByText(/平台状态 已断开/).waitFor();
    await teacher.getByText(/revocation_failed · unsupported/).waitFor();
    teacher.once("dialog", dialog => dialog.accept());
    await btn(teacher, "显式清理").click();
    await job(teacher);
    await teacher.getByText("已删除", { exact: true }).waitFor();
    console.log("PASS platform disconnect, separate unsupported remote revocation, explicit cleanup");
    await btn(admin, "模板版本").click();
    await btn(admin, "复制到新草稿").click();
    const editor = admin.getByLabel("模板定义（JSON）");
    assert.equal(JSON.parse(await editor.inputValue()).metadata.name, definition.metadata.name);
    await editor.fill(JSON.stringify({ metadata: null }));
    await btn(admin, "保存草稿").click();
    await heading(admin, /未命名草稿/).waitFor();
    await admin.getByLabel("草稿定义（JSON）").fill(JSON.stringify(definition));
    await btn(admin, "保存修改").click();
    await admin.getByText("草稿已保存", { exact: true }).waitFor();
    await teacher.context().clearCookies();
    await btn(teacher, "退出登录").click();
    await heading(teacher, "登录").waitFor();
    console.log("PASS incomplete draft remains editable and invalidated session returns to login");
    console.log("Chrome " + browser.version());
  } finally {
    await browser.close();
  }
})().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
