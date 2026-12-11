const { pollUrl, pollInterval } = document.body.dataset;
const refreshButton = document.querySelector("[data-refresh]");
const pollError = document.querySelector("[data-poll-error]");
const announcement = document.querySelector("[data-announcement]");
const navigation = [...document.querySelectorAll(".app-nav a")];
const filters = [...document.querySelectorAll("[data-filter]")];
let refreshing = false;

function updateNavigation() {
    const target = document.getElementById(location.hash.slice(1));
    const active = navigation.find(link => target?.closest(link.hash)) ?? navigation[0];
    for (const link of navigation) {
        if (link === active) {
            link.setAttribute("aria-current", "location");
        } else {
            link.removeAttribute("aria-current");
        }
    }
}

function applyFilter(input) {
    const table = document.getElementById(input.dataset.filter);
    if (!table) return;

    const query = input.value.trim().toLowerCase();
    let found = false;
    for (const row of table.querySelectorAll("[data-filter-row]")) {
        row.hidden = !row.dataset.filterRow.toLowerCase().includes(query);
        found ||= !row.hidden;
    }
    table.querySelector("[data-filter-empty]").hidden = found;
}

function replaceLiveContent(snapshot) {
    const updates = new Map(
        [...snapshot.querySelectorAll("[data-live]")].map(element => [element.dataset.live, element])
    );
    if (updates.size === 0) {
        throw new Error("Missing status fragments");
    }

    const selection = document.getSelection();
    for (const current of document.querySelectorAll("[data-live]")) {
        const next = updates.get(current.dataset.live);
        const hasSelection = selection && !selection.isCollapsed && current.contains(selection.anchorNode);
        if (!next || current.isEqualNode(next) || current.contains(document.activeElement) || hasSelection) {
            continue;
        }
        const scrollLeft = current.querySelector(".table-scroll")?.scrollLeft ?? 0;
        const replacement = document.importNode(next, true);
        current.replaceWith(replacement);
        const scroller = replacement.querySelector(".table-scroll");
        if (scroller) scroller.scrollLeft = scrollLeft;
    }
    filters.forEach(applyFilter);
}

async function refresh(manual = false) {
    if (refreshing || (!manual && document.hidden)) return;

    refreshing = true;
    try {
        const response = await fetch(pollUrl, { cache: "no-store", signal: AbortSignal.timeout(6000) });
        if (!response.ok) throw new Error(`Status request failed (${response.status})`);

        const snapshot = new DOMParser().parseFromString(await response.text(), "text/html");
        replaceLiveContent(snapshot);
        pollError.hidden = true;
        if (manual) announcement.textContent = "状态已更新";
    } catch {
        pollError.hidden = false;
    } finally {
        refreshing = false;
    }
}

for (const input of filters) {
    input.hidden = false;
    input.addEventListener("input", () => applyFilter(input));
}
for (const button of document.querySelectorAll("[data-copy]")) {
    if (!button.dataset.copy || !navigator.clipboard) continue;

    button.hidden = false;
    button.addEventListener("click", async () => {
        try {
            await navigator.clipboard.writeText(button.dataset.copy);
            announcement.textContent = "节点 ID 已复制";
            button.textContent = "已复制";
        } catch {
            announcement.textContent = "复制失败，请手动选择节点 ID";
            button.textContent = "复制失败";
        }
        window.setTimeout(() => { button.textContent = "复制"; }, 1800);
    });
}

updateNavigation();
window.addEventListener("hashchange", updateNavigation);
refreshButton.hidden = false;
refreshButton.addEventListener("click", () => refresh(true));
document.addEventListener("visibilitychange", () => refresh());
window.setInterval(refresh, Number(pollInterval));
