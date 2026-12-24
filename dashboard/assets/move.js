// move.js
// Taps and keys on the Planner's beds.
// To move a block, tap it, then tap where it goes. Or from the keyboard: Enter to pick
// it up, the arrows to move, Enter to drop, Escape to stop.
// To mark an empty square as a path or to keep it empty, tap it; tap it again to clear it.
// This only offers places. planner.py decides where everything ends up.
window.bedMove = (() => {
    let move = null;   // the block being moved, and everywhere it can go
    let root = null;   // the bed it's in
    let focus = null;  // what to put the keyboard back on once the bed is redrawn: {bed, find}
    let waiting = 0;   // until when to wait for the last move to be drawn, in case it never is

    const ask = data => dash_clientside.set_props("bed-asked", {data: {...data, when: Date.now()}});
    const grid = () => root.querySelector(".bed-grid");
    const size = () => ({rows: +grid().dataset.rows, cols: +grid().dataset.cols});
    const say = text => root && dash_clientside.set_props({type: "bed-status", bed: root.dataset.bed}, {children: text});
    const where = ([row, col]) => `row ${row + 1} from the north, column ${col + 1}`;
    const words = name => name.toLowerCase();
    const place = square => [+square.dataset.row, +square.dataset.col];

    // The squares a block covers, filled row by row as planner.py does
    const cells = (row, col, across, count) =>
        Array.from({length: count}, (_, i) => [row + Math.floor(i / across), col + i % across]);

    function read(block) {
        const d = block.dataset;
        return {plant: d.plant, group: d.group, row: +d.row, col: +d.col, across: +d.across, count: +d.cells,
                trellis: d.trellis === "1", fixed: d.fixed === "1"};
    }

    // One entry for each block, though corn is drawn as several
    function blocks() {
        const seen = new Map();
        for (const b of grid().querySelectorAll(".block")) if (!seen.has(b.dataset.group)) seen.set(b.dataset.group, read(b));
        return [...seen.values()];
    }

    function pick(button) {
        stop();
        root = button.closest("[data-bed]");
        // The next move is worked out from the drawing, so it has to show the last one
        if (Date.now() < waiting) return;
        if (!grid().querySelector(".square:not(.marked)")) return say("The bed is full. Lower a count or make the bed bigger, and then you can move plants.");
        const block = read(button), {rows, cols} = size();
        const taken = new Set([...grid().querySelectorAll(".square.marked")].map(square => place(square).join()));
        for (const other of blocks()) if (other.group !== block.group)
            for (const cell of cells(other.row, other.col, other.across, other.count)) taken.add(cell.join());
        const spots = [];
        for (let row = 0; row < (block.trellis ? 1 : rows); row++)
            for (let col = 0; col + block.across <= cols; col++)
                if (cells(row, col, block.across, block.count).every(([r, c]) => r < rows && !taken.has(`${r},${c}`))) spots.push([row, col]);
        const first = grid().querySelector(`[data-group="${block.group}"]`);
        move = {...block, spots: spots, at: [block.row, block.col], button: first};
        first.focus();
        for (const b of grid().querySelectorAll(`[data-group="${block.group}"]`)) b.classList.add("moving");
        // Only squares it could cover are offered
        const offered = new Set(spots.flatMap(([r, c]) => cells(r, c, block.across, block.count).map(String)));
        for (const square of grid().querySelectorAll(".square")) square.classList.toggle("offer", offered.has(place(square).join()));
        say(spots.length > 1 ? `Moving ${words(block.plant)}: tap a square${matchMedia("(hover: hover)").matches ? ", or use the arrow keys" : ""}.`
            : `There's nowhere else for ${words(block.plant)} to go. Tap it again to stop.`);
    }

    function stop() {
        document.querySelectorAll(".bed .moving").forEach(b => b.classList.remove("moving"));
        document.querySelectorAll(".bed .offer").forEach(s => s.classList.remove("offer"));
        document.querySelectorAll(".bed .ghost").forEach(g => g.remove());
        move = null;
    }

    function cancel() {
        const name = move.plant;
        stop();
        say(`${name} stays where it was.`);
    }

    function drop([row, col]) {
        const {plant, group, across} = move, bed = root.dataset.bed;
        const keep = blocks().filter(b => b.plant === plant && b.fixed && b.group !== group).map(b => [b.row, b.col, b.across]);
        focus = {bed: bed, find: `.block[data-plant="${CSS.escape(plant)}"][data-row="${row}"][data-col="${col}"]`};
        waiting = Date.now() + 5000;
        stop();
        say(`${plant} moved to ${where([row, col])}.`);
        ask({do: "move", bed: bed, plant: plant, keep: keep, to: [row, col, across]});
    }

    function mark(square) {
        root = square.closest("[data-bed]");
        const same = `.square[data-row="${square.dataset.row}"][data-col="${square.dataset.col}"]`;
        // A second tap before the first is drawn would be described wrongly
        if (focus?.find === same && focus.bed === root.dataset.bed && Date.now() - focus.when < 2000) return;
        const [row, col] = place(square), as = root.querySelector(".mark-as input:checked")?.value || "path";
        focus = {bed: root.dataset.bed, find: same, when: Date.now()};
        const now = square.classList.contains("marked") ? "is empty again" : as === "path" ? "is a path" : "will be kept empty";
        say(`Row ${row + 1} from the north, column ${col + 1} ${now}.`);
        ask({do: "mark", bed: root.dataset.bed, row: row, col: col, as: as});
    }

    // The spot that covers the tapped square, with its corner on it if that fits
    function covering([row, col]) {
        const far = ([r, c]) => (row - r) + (col - c);
        return move.spots.filter(([r, c]) => cells(r, c, move.across, move.count).some(cell => cell[0] === row && cell[1] === col))
            .sort((a, b) => far(a) - far(b))[0];
    }

    // The nearest of these places that way, over anything between
    function toward([row, col], places, down, right) {
        return places.map(([r, c]) => ({spot: [r, c], along: (r - row) * down + (c - col) * right, aside: Math.abs((r - row) * right) + Math.abs((c - col) * down)}))
            .filter(s => s.along > 0).sort((a, b) => a.along + 3 * a.aside - b.along - 3 * b.aside)[0]?.spot;
    }

    function step(...way) {
        const next = toward(move.at, move.spots, ...way);
        if (!next) return say("It can't go any further that way.");
        move.at = next;
        document.querySelectorAll(".bed .ghost").forEach(g => g.remove());
        const ghost = document.createElement("div"), deep = Math.ceil(move.count / move.across);
        ghost.className = "ghost";
        ghost.style.gridArea = `${move.at[0] + 1} / ${move.at[1] + 1} / span ${deep} / span ${move.across}`;
        grid().append(ghost);
        say(`${move.plant} to ${where(move.at)}. Press Enter to drop it.`);
    }

    // Only one empty square in a bed is a stop for the Tab key. The arrows reach the rest.
    function walk(square, way) {
        const all = [...square.parentElement.querySelectorAll(".square")], next = toward(place(square), all.map(place), ...way);
        if (!next) return;
        const to = all.find(s => place(s).join() === next.join());
        square.tabIndex = -1;
        to.tabIndex = 0;
        to.focus();
    }

    document.addEventListener("click", e => {
        const button = e.target.closest?.("[data-do]");
        if (button) {
            const bed = button.dataset.bed || button.closest("[data-bed]")?.dataset.bed;
            stop();
            if (button.dataset.do === "auto") {
                root = button.closest("[data-bed]");
                say("Every plant you moved is back where the planner puts it.");
                root.querySelector(".arrange-by input:checked")?.focus();  // the button is about to go
            }
            ask({do: button.dataset.do, bed: bed, plant: button.dataset.plant});
            // These buttons go away too, so the keyboard moves to where the result is
            const next = {remove: "beds-said", undo: "beds-said", "add-to": "add-plant"}[button.dataset.do];
            if (next) setTimeout(() => document.getElementById(next)?.focus(), 50);
            return;
        }
        const block = e.target.closest?.(".bed .block"), square = e.target.closest?.(".bed .square");
        if (block) return move && root.contains(block) && block.dataset.group === move.group ? cancel() : pick(block);
        if (!square) return;
        if (!move) return mark(square);
        const spot = root.contains(square) && covering(place(square));
        if (spot) drop(spot);
    });
    document.addEventListener("keydown", e => {
        const way = {ArrowUp: [-1, 0], ArrowDown: [1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1]}[e.key];
        const enter = e.key === "Enter" || e.key === " ";
        const square = !move && e.target.closest?.(".bed .square");
        if (square && (way || enter)) {
            e.preventDefault();
            return way ? walk(square, way) : mark(square);
        }
        if (!move) return;
        const onBlock = document.activeElement === move.button;
        if (e.key === "Escape") { e.preventDefault(); cancel(); }
        else if (way && onBlock) { e.preventDefault(); step(...way); }
        else if (enter && onBlock) {
            e.preventDefault();  // or the button would also be clicked
            const moved = move.at[0] !== move.row || move.at[1] !== move.col;
            moved ? drop(move.at) : cancel();
        }
    });

    return {
        drawn() {
            waiting = 0;
            // Every bed has the same boxes and buttons, so a screen reader is told which bed they're in
            for (const bed of document.querySelectorAll(".one-bed")) {
                const name = bed.querySelector(".bed-name input, input.bed-name")?.value || "Bed with no name";
                bed.setAttribute("aria-label", name);
                bed.querySelector("[data-do=remove]").setAttribute("aria-label", `Remove ${name}`);
            }
            if (move) say(`The bed changed, so ${words(move.plant)} wasn't moved.`);
            stop();
            if (!focus) return;
            const {bed, find} = focus;
            focus = null;
            requestAnimationFrame(() => {
                const back = document.querySelector(`[data-bed="${bed}"] ${find}`);
                if (!back) return;
                if (back.matches(".square")) {
                    back.parentElement.querySelectorAll(".square[tabindex='0']").forEach(s => { s.tabIndex = -1; });
                    back.tabIndex = 0;
                }
                back.focus({preventScroll: true});
            });
        },
    };
})();
