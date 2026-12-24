// beds.js
// Changing the Planner's beds: sizes and counts, adding and removing beds and plants,
// marks and moves. It all happens here in the browser, so nothing typed waits for the
// server. callbacks/planner.py names each function and says what it fills in.
window.dash_clientside = window.dash_clientside || {};
window.dash_clientside.beds = (() => {
    const same = () => window.dash_clientside.no_update;
    const whole = (value, low, high) => Number.isInteger(value) && value >= low && value <= high;
    const MOST = 8;  // MOST_BEDS in saved_plan.py

    // Which plants are in each bed. As almanac.in_beds does it: the first bed has every
    // picked plant that no other bed has, plus any it shares.
    function inBeds(beds, picked, starters) {
        if (!picked.length) return beds.map((_, i) => i ? [] : starters);
        const elsewhere = new Set(beds.slice(1).flatMap(bed => bed.plants || []));
        return beds.map((bed, i) => picked.filter(p => (bed.plants || []).includes(p) || (!i && !elsewhere.has(p))));
    }

    // The way to the first component inside this one that passes the test: [2, "props", "children", 0]
    function find(node, test, way = []) {
        if (Array.isArray(node)) {
            for (let i = 0; i < node.length; i++) { const hit = find(node[i], test, [...way, i]); if (hit) return hit; }
            return null;
        }
        if (!node?.props) return null;
        return test(node.props) ? way : find(node.props.children, test, [...way, "props", "children"]);
    }
    const ofType = type => props => props.id?.type === type;
    const at = (node, way) => way.reduce((part, key) => part[key], node);

    // "%COUNT#" becomes a number and %NAME% text. One pass, so a name can hold anything, even %PLANT% or $'.
    const filled = (template, words) => JSON.parse(JSON.stringify(template).replace(/"%([A-Z]+)#"|%([A-Z]+)%/g,
        (all, number, text) => number in words ? JSON.stringify(words[number]) : text in words ? JSON.stringify(String(words[text])).slice(1, -1) : all));

    // Gives each list the plants its bed has now. This patches the rows that change and no
    // others: replacing a list put back the old number in a box someone had just typed in.
    function setRows(patch, sections, beds, names, spaces, templates) {
        sections.forEach((section, i) => {
            const way = [...find(section, ofType("bed-rows"), [i]), "props", "children"];
            const listed = at(sections, way).map(row => at(row, find(row, ofType("count"))).props.id.plant);
            for (let k = listed.length - 1; k >= 0; k--) if (!names[i].includes(listed[k])) { listed.splice(k, 1); patch.delete([...way, k]); }
            names[i].forEach((p, k) => {
                if (listed[k] === p) return;
                listed.splice(k, 0, p);
                patch.insert(way, k, filled(templates.row, {BED: beds[i].id, PLANT: p, COUNT: beds[i].counts[p] ?? spaces[p].start}));
            });
        });
    }

    function setPlants(bed, plants) {
        if (plants.length) bed.plants = plants; else delete bed.plants;
    }

    // One plant into one bed, keeping it in any bed that has it
    function put(beds, picked, starters, name, i) {
        const names = inBeds(beds, picked, starters);
        if (names[0].includes(name) && i) setPlants(beds[0], [...new Set([...(beds[0].plants || []), name])]);
        if (i || beds.slice(1).some(bed => (bed.plants || []).includes(name)))
            setPlants(beds[i], [...new Set([...(beds[i].plants || []), name])]);
        // Adding to the starter plants picks them all, so nothing on the screen disappears
        const all = picked.length ? picked : starters;
        return all.includes(name) ? all : [...all, name];
    }

    const kinds = {
        move({plant, keep, to}, bed) { bed.at = {...bed.at, [plant]: [...keep, to]}; },
        auto(_, bed) { delete bed.at; },
        // Marks what isn't marked, and clears what is
        mark({row, col, as}, bed) {
            const at = spot => spot[0] === row && spot[1] === col;
            const marked = ["path", "keep"].some(kind => bed[kind]?.some(at));
            for (const kind of ["path", "keep"]) {
                const left = (bed[kind] || []).filter(spot => !at(spot));
                if (!marked && kind === as) left.push([row, col]);
                if (left.length) bed[kind] = left; else delete bed[kind];
            }
        },
    };

    return {
        // Everything someone asks for by a tap or a key: see move.js, which fills in "asked"
        change(asked, name, sections, store, picked, spaces, templates, starters, removed) {
            const no = same(), out = {sections: no, beds: no, picked: no, removed: no, value: no, ask: no, said: no};
            const done = () => [out.sections, out.beds, out.picked, out.removed, out.value, out.ask, out.said];
            if (!store) return done();
            const byName = window.dash_clientside.callback_context.triggered_id === "add-plant";
            const what = byName ? "add-plant" : asked?.do;
            const beds = structuredClone(store), i = beds.findIndex(bed => bed.id === asked?.bed);
            if (kinds[what]) {
                if (i >= 0) { kinds[what](asked, beds[i]); out.beds = beds; }
                return done();
            }
            sections = [...sections];
            const patch = new window.dash_clientside.Patch();
            let picks = picked;
            const finish = () => {
                setRows(patch, sections, beds, inBeds(beds, picks, starters), spaces, templates);
                // The only bed can't be removed
                sections.forEach((section, n) => patch.assign([...find(section, ofType("remove"), [n]), "props", "style"], beds.length > 1 ? {} : {display: "none"}));
                Object.assign(out, {sections: patch.build(), beds: beds});
                if (picks !== picked) out.picked = picks;
                return done();
            };
            if (what === "add-plant") {
                if (!name) return done();  // emptied, by hand or because the plant was just added
                const names = inBeds(beds, picked, starters), open = beds.filter((_, n) => !names[n].includes(name));
                if (beds.length > 1) {
                    out.ask = [filled(templates.ask, {PLANT: name}), ...open.map(bed => filled(templates.choice, {BED: bed.id, NAME: bed.name, PLANT: name}))];
                    return done();
                }
                picks = put(beds, picked, starters, name, 0);
                Object.assign(out, {value: null, ask: `${name} is in ${beds[0].name}.`});
                return finish();
            }
            if (what === "add-to" && i >= 0) {
                picks = put(beds, picked, starters, asked.plant, i);
                Object.assign(out, {value: null, ask: `${asked.plant} is in ${beds[i].name}.`});
                return finish();
            }
            if (what === "add-bed") {
                if (beds.length >= MOST) { out.said = `A plan holds ${MOST} beds at most.`; return done(); }
                const ids = beds.map(bed => +bed.id).concat(removed ? +removed.bed.id : 0), id = String(Math.max(...ids) + 1);
                const taken = new Set(beds.map(bed => bed.name));
                let n = 1;
                while (taken.has(`Bed ${n}`)) n++;
                beds.push({id: id, name: `Bed ${n}`, width: 4, length: 8, mode: "out", counts: {}});
                const section = filled(templates.bed, {BED: id, NAME: `Bed ${n}`});
                sections.push(section);
                patch.append([], section);
                Object.assign(out, {ask: [], value: null, said: `Bed ${n} is ready, below the others. Pick a plant to add to it.`});
                return finish();
            }
            if (what === "remove" && i >= 0 && beds.length > 1) {
                const names = inBeds(beds, picked, starters), [bed] = beds.splice(i, 1), [section] = sections.splice(i, 1);
                patch.delete([i]);
                // A plant that was only in this bed is still picked, so the first bed lists it, with none planted
                // The starter plants aren't picked. They move to the next bed as they were.
                const alone = !picked.length ? [] : names[i].filter(p => !names.some((list, n) => n !== i && list.includes(p)));
                const before = alone.map(p => [p, beds[0].counts[p] ?? null]);
                for (const p of alone) beds[0].counts[p] = 0;
                const some = alone.length === 1 ? `${alone[0]} is` : `Its ${alone.length} plants are`;
                Object.assign(out, {ask: [], value: null, removed: {bed: bed, section: section, index: i, first: beds[0].id, before: before},
                    said: `${bed.name} was removed.${alone.length ? ` ${some} still picked, so ${beds[0].name} lists ${alone.length === 1 ? "it" : "them"} with a count of 0.` : ""}`});
                return finish();
            }
            if (what === "undo" && removed) {
                if (beds.length >= MOST) { out.said = `A plan holds ${MOST} beds at most.`; return done(); }
                const first = beds.find(bed => bed.id === removed.first), back = removed.before.map(([p]) => p);
                const bed = structuredClone(removed.bed);
                if (first) {
                    // Plants added to the first bed since then stay in it
                    if (removed.index === 0) setPlants(first, inBeds(beds, picked, starters)[0].filter(p => picked.length && !(back.includes(p) && first.counts[p] === 0)));
                    for (const [p, count] of removed.before) {
                        if (first.counts[p] !== 0) {
                            // Someone planted it there in the meantime, so now it's in both
                            for (const each of [first, bed]) setPlants(each, [...new Set([...(each.plants || []), p])]);
                        } else if (count === null) delete first.counts[p];
                        else first.counts[p] = count;
                    }
                }
                beds.splice(removed.index, 0, bed);
                sections.splice(removed.index, 0, removed.section);
                patch.insert([], removed.index, removed.section);
                Object.assign(out, {ask: [], value: null, removed: null, said: `${removed.bed.name} is back.`});
                return finish();
            }
            return done();
        },

        // Dash sends nothing for a number out of range, the same as for an empty box, so this
        // looks at the box itself. Empty means none; anything else unusable keeps the last count.
        size(names, widths, lengths, modes, arranged, edges, counts, ids, rows, old, spaces) {
            const beds = structuredClone(old || []), sizes = [], kept = {}, each = [], totals = [];
            ids.forEach((id, i) => {
                const bed = beds.find(b => b.id === id.bed), width = widths[i], length = lengths[i];
                if (!bed) return sizes.push("");
                bed.name = (names[i] || "").replace(/\s+/g, " ").trim() || `Bed ${beds.indexOf(bed) + 1}`;
                if (whole(width, 1, 20)) bed.width = width;
                if (whole(length, 1, 40)) bed.length = length;
                bed.mode = modes[i];
                if (arranged[i] !== "height") bed.arrange = arranged[i]; else delete bed.arrange;
                if (edges[i] !== "south") bed.water = edges[i]; else delete bed.water;
                sizes.push(whole(width, 1, 20) && whole(length, 1, 40) ? "" :
                    `A bed can be 1 to 20 feet by 1 to 40 feet, in whole feet. This one is still ${bed.width} by ${bed.length}.`);
            });
            rows.forEach((id, i) => {
                const bed = beds.find(b => b.id === id.bed);
                if (!bed) { each.push(same()); totals.push(same()); return; }
                const start = spaces[id.plant].start, space = spaces[id.plant][bed.mode];
                const before = bed.counts[id.plant] ?? start, block = space.across * space.deep;
                let count = counts[i];
                if (!whole(count, 0, 999)) {
                    const box = document.getElementById(JSON.stringify(id, Object.keys(id).sort()));
                    const empty = !box || (box.value === "" && !box.validity.badInput);
                    count = empty ? 0 : before;
                    if (!empty) (kept[id.bed] ??= []).push(`${id.plant} is still ${before}.`);
                }
                each.push(space.per > 1 ? `${space.per}/sq ft` : `× ${block} sq ft`);
                totals.push(String(count ? Math.max(Math.ceil(count / space.per), space.together) * block : 0));
                // The starting count is worked out again each time, so it isn't kept
                if (count === start) delete bed.counts[id.plant]; else bed.counts[id.plant] = count;
            });
            return [JSON.stringify(beds) === JSON.stringify(old) ? same() : beds, sizes,
                    ids.map(id => kept[id.bed] ? `A count is a whole number from 0 to 999. ${kept[id.bed].join(" ")}` : ""),
                    edges.map((_, i) => arranged[i] === "water" ? {} : {display: "none"}), each, totals];
        },

        // Puts what the server drew into each bed
        show(drawn, ids) {
            const parts = ["squares", "fit", "class", "bed", "loose", "left_out", "trellis", "rows_class", "free", "groups", "mixed", "starters", "style", "auto_style"];
            return parts.map(part => ids.map(id => drawn?.[id.bed] ? drawn[id.bed][part] : same()));
        },

        // The plants that could still go in some bed
        options(_, store, picked, spaces, starters) {
            if (!store) return same();
            const names = inBeds(store, picked, starters);
            return Object.keys(spaces).filter(p => !names.every(list => list.includes(p)));
        },
    };
})();
