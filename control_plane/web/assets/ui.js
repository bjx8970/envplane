// Small, local SVGs keep the console usable on offline lab networks.
const paths = {
  cube: "m12 2 9 5v10l-9 5-9-5V7z M3 7l9 5 9-5M12 12v10",
  book: "M12 6Q7 3 2 5v14q5-2 10 1 5-3 10-1V5q-5-2-10 1v14",
  layers: "m12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5",
  plug: "m14 7 3-3m0 6 3-3M13 5l6 6-4 4a4.25 4.25 0 0 1-6-6zM9 15l-3 3M2 17l5 5",
  users: "M3 21v-2a5 5 0 0 1 5-5h3a5 5 0 0 1 5 5v2M9.5 3a4 4 0 1 0 .01 8 4 4 0 0 0-.01-8M16 3a4 4 0 0 1 0 8m2 3q4 1 4 7",
  pulse: "M2 12h5l3-9 4 18 3-9h5",
  user: "M4 21v-1a7 6 0 0 1 7-6h2a7 6 0 0 1 7 6v1M12 3a4 4 0 1 0 .01 8A4 4 0 0 0 12 3Z",
  lock: "M6 10h12q2 0 2 2v7q0 2-2 2H6q-2 0-2-2v-7q0-2 2-2ZM8 10V7a4 4 0 1 1 8 0v3m-4 5v2",
  eye: "M2 12Q12-3 22 12 12 27 2 12ZM12 9a3 3 0 1 0 .01 6A3 3 0 0 0 12 9Z",
  hidden: "M3 3l18 18M2 12q2-3 5-5m3-2q7-1 12 7l-3 4M2 12q6 9 14 6",
  next: "m9 6 6 6-6 6",
  arrow: "M4 12h16m-7-7 7 7-7 7",
  plus: "M5 12h14M12 5v14",
  search: "M10 3a7 7 0 1 0 .01 14A7 7 0 0 0 10 3Zm5 12 6 6",
  list: "M8 5h13M8 12h13M8 19h13M3 5h.5M3 12h.5M3 19h.5",
  grid: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  menu: "M3 5h18M3 12h18M3 19h18",
  close: "M5 5l14 14M5 19 19 5",
  exit: "M10 3H4v18h6m-1-9h12m-5-5 5 5-5 5",
  refresh: "M20 10a8 8 0 1 0-1 7m1-13v6h-6",
  time: "M12 3a9 9 0 1 0 .01 18A9 9 0 0 0 12 3ZM12 7v5l4 2",
  terminal: "m4 6 6 6-6 6m9 0h7",
  quota: "M21 13a9 9 0 1 1-10-10v10ZM15 3v6h6a9 9 0 0 0-6-6Z",
  trash: "M3 6h18M9 6V3h6v3M6 6l1 15h10l1-15m-8 4v7m4-7v7",
  check: "m5 12 5 5L20 7",
  expand: "M3 9V3h6m6 0h6v6M3 15v6h6m6 0h6v-6",
};

export function icon(name) {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("aria-hidden", "true");
  const path = document.createElementNS(ns, "path");
  path.setAttribute("d", paths[name]);
  svg.append(path);
  return svg;
}

export const roles = { student: "学生", teacher: "教师", admin: "管理员" };
const states = {
  degraded: "已降级", ready: "已就绪", creating: "创建中", deleting: "清理中", create_failed: "创建失败",
  delete_failed: "清理失败", deleted: "已删除", blocked: "已阻断", unknown: "未知",
  queued: "排队中", running: "执行中", succeeded: "成功", failed: "失败", cancelled: "已取消",
  cancel_requested: "取消中", pending: "等待中", waiting_external: "等待外部结果",
  active: "已连接", disconnected: "已断开", closed: "已关闭", opening: "连接中", closing: "关闭中",
  draft: "草稿", published: "已发布", disabled: "已停用", online: "在线", offline: "离线",
  allocated: "已使用", reserved: "已预留", quarantined: "已隔离", enabled: "已启用",
};
export function statusLabel(key) {
  return Object.hasOwn(states, key) ? states[key] : key;
}

export function el(tag, content = "", attrs = {}) {
  const node = document.createElement(tag);
  node.textContent = content;
  for (const [key, value] of Object.entries(attrs)) {
    if (value !== undefined && value !== null) node.setAttribute(key, value);
  }
  return node;
}

export function badge(value) {
  return el("span", statusLabel(value), { class: "badge", "data-state": value });
}

export function search(placeholder, onSearch) {
  const box = el("div", "", { class: "search" });
  const input = el("input", "", { type: "search", placeholder, "aria-label": placeholder });
  input.addEventListener("input", () => onSearch(input.value.trim().toLowerCase()));
  box.append(icon("search"), input);
  return box;
}

export function dateText(value) {
  if (!value) return "—";
  return new Date(value).toLocaleString("zh-CN", {
    year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}

export const errors = {
  invalid_login: "用户名或密码错误，请重新输入。",
  authentication_required: "登录已过期，请重新登录。",
  csrf_denied: "会话已更新，请重新登录后再试。",
  forbidden: "当前账户没有操作权限，请确认授权是否已变更。",
  quota_exceeded: "教师配额不足，请检查剩余额度。",
  capacity_unavailable: "执行容量已满，请稍后重试。",
  service_unavailable: "服务暂不可用，请稍后重试。",
  dependency_unavailable: "执行依赖暂不可用，请联系管理员。",
  invalid_input: "提交内容不符合要求，请检查输入。",
  invalid_template_value: "模板或参数校验失败，请检查字段、类型和插件配置。",
  conflict: "数据已发生变化或存在冲突，请刷新后重试。",
  plugin_failure: "插件未能完成请求，请联系管理员。",
};
