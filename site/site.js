for (const button of document.querySelectorAll(".snippet button")) {
    const code = button.closest(".snippet").querySelector("code");
    let reset;
    button.hidden = false;
    button.addEventListener("click", async () => {
        try {
            await navigator.clipboard.writeText(code.textContent);
            button.textContent = "Copied";
        } catch {
            const range = document.createRange();
            range.selectNodeContents(code);
            window.getSelection().removeAllRanges();
            window.getSelection().addRange(range);
            button.textContent = "Select & copy";
        }
        clearTimeout(reset);
        reset = setTimeout(() => { button.textContent = "Copy"; }, 2000);
    });
}

// First two batches mirror apache-spark/streaming-upsert/tests/basis-smoke.sh.
// The last batch illustrates a stale event after checkpoint recovery.
const batches = [
    [{ seq: 1, name: "Alice", deleted: false }],
    [{ seq: 2, name: "Alicia", deleted: false }, { seq: 3, name: null, deleted: true }],
    [{ seq: 2, name: "Alicia", deleted: false }],
];
const explanations = [
    "The first batch inserts Alice at sequence 1. Spark records the stream’s progress in its checkpoint.",
    "The update supplies Alicia. The soft delete at sequence 3 keeps that name and marks the row deleted.",
    "Sequence 2 is older than the stored sequence 3. The late update cannot undo the soft delete.",
];

function row(event) {
    const code = document.createElement("code");
    for (const value of ["seq " + event.seq, event.name ?? "NULL", event.deleted ? "deleted" : "active"]) {
        const span = document.createElement("span");
        span.textContent = value;
        code.append(span);
    }
    return code;
}

const choices = document.querySelectorAll("[data-batch]");
function show(index) {
    // Replay in sequence order so visitors can jump directly to any batch.
    let stored;
    for (const event of batches.slice(0, index + 1).flat()) {
        if (stored && event.seq <= stored.seq) continue;
        stored = { ...event, name: event.deleted ? stored.name : event.name };
    }
    document.querySelector("#incoming").replaceChildren(...batches[index].map(row));
    document.querySelector("#routes").setAttribute("d", batches[index].length === 1
        ? "M0 20 H61"
        : "M0 8 C32 8 22 20 46 20 H61 M0 32 C32 32 22 20 46 20");
    document.querySelector("#stored").replaceChildren(row(stored));
    document.querySelector("#explanation").textContent = explanations[index];
    for (const button of choices) {
        button.setAttribute("aria-pressed", Number(button.dataset.batch) === index);
    }
}

for (const button of choices) {
    button.addEventListener("click", () => show(Number(button.dataset.batch)));
}
show(1);
document.querySelector("#example").hidden = false;
