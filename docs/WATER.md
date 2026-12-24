# Water needs

`data/plant_water.csv` says whether each plant needs little, some or a lot of water, and where that came from. It loads into the database as `plant_water`, and the planner uses it to keep plants with the same need together. Check it with `python scripts/check_spacing.py`.

It has its own file because `plant_spacing.csv` already has a source for each row, and this is a different source.

## What the groups mean
| Group | Plants | Meaning |
|---|---|---|
| **low** | 96 | A source calls it drought tolerant or low water use, or gives it an inch a week or less. |
| **medium** | 119 | Regular watering: about 1 to 1.5 inches a week, up to 2. |
| **high** | 69 | A source says it isn't drought-resistant, has shallow roots that need frequent water, or can't dry out. |

**These are groups, not amounts.** They say which plants can share a drip zone. Every plant needs regular water until it's established, including the low group.

`confidence` works as it does in [SPACING.md](SPACING.md): **sourced** (121) names this plant, **derived** (89) names a close relative or the wider group, and **estimated** (74) is our judgment, with the reason in `notes`.

## Which source wins
1. **Oregon State Extension.** Its [vegetable article](https://extension.oregonstate.edu/news/grow-drought-tolerant-vegetables-save-water-garden) sorts crops the way this table does, and tells gardeners to group them. Its [perennial profiles](https://extension.oregonstate.edu/gallery/fire-resistant-plant-profiles-perennials) rate each flower low or moderate, and its berry guides give inches a week.
2. **Other Extension services,** each for what it covers best: [Utah State](https://extension.usu.edu/yardandgarden/research/water-recommendations-for-vegetables.pdf) for the vegetables OSU doesn't name, [UC Master Gardeners](https://class.ucanr.edu/sites/default/files/2021-04/348683.pdf) for herbs, [Colorado State](https://extension.colostate.edu/resource/xeriscaping-perennials-and-annual-flowers/) for annual flowers. UMass, Missouri and Iowa State fill gaps.
3. **An estimate,** if none of them names the plant.

Every linked page was read on 2026-12-24. UC Davis's WUCOLS database rates thousands of garden plants, but it blocks automated reading, so it isn't used. It's the best place to check the flower estimates by hand.

## Where sources disagree
- **Tomatoes, squash, melons and beans:** OSU says they tolerate drought once they've had water early on, so they're low. Utah State still gives them 1 to 2 inches a week, and UMass counts 24 inches a season for tomatoes. OSU wins because its advice is for Oregon. Uneven water can still crack tomatoes.
- **Peas and the cabbage family:** Utah State gives peas half an inch to an inch a week, and kale and broccoli as little as half an inch. OSU says they aren't drought-resistant, so they're high.
- **Cilantro and nasturtium:** one source says regular water and another says little. Both are medium.
- **Geranium, pansy, monarda and foxglove:** UMass calls them drought tolerant, but another source gives them regular water. All are medium.

## Weak spots
- **Radishes** are medium because they need steady water, though the amount is small.
- **74 plants are estimates,** mostly bulbs, unusual greens and berry bushes.
- **Weather and soil matter more than the group.** Sandy soil and Bend's dry air raise every plant's need.
- **No gardener has reviewed this table.**
