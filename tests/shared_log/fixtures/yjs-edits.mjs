import * as Y from "yjs"

const WORDS = ["a", "bé", "😀", "नमस्ते", "\n", "**x**"]
const STEPS = 50
const hex = (bytes) => Buffer.from(bytes).toString("hex")

let seed = 5
const roll = (sides) => {
  seed = (seed * 1103515245 + 12345) & 0x7fffffff
  return seed % sides
}

const place = (text) => {
  const letters = [...text]
  const at = roll(letters.length + 1)
  return { at: letters.slice(0, at).join("").length, letter: letters[at] }
}

function run() {
  const docs = [11, 12].map((clientID) => Object.assign(new Y.Doc(), { clientID }))
  const texts = docs.map((doc) => doc.getText("markdown"))
  const undo = texts.map((text) => new Y.UndoManager(text, { captureTimeout: 0 }))
  const log = []
  const seen = [0, 0]
  docs.forEach((doc, who) =>
    doc.on("update", (update, origin) => origin === "other" || log.push({ who, update })),
  )
  const catchUp = (who) => {
    for (; seen[who] < log.length; seen[who] += 1) {
      const next = log[seen[who]]
      if (next.who !== who) Y.applyUpdate(docs[who], next.update, "other")
    }
  }
  for (let step = 0; step < STEPS; step += 1) {
    const who = roll(2)
    const kind = roll(8)
    const { at, letter } = place(texts[who].toString())
    if (kind < 4) texts[who].insert(at, WORDS[roll(WORDS.length)])
    else if (kind === 4 && letter) texts[who].delete(at, letter.length)
    else if (kind === 5) undo[who].undo()
    else if (kind === 6) undo[who].redo()
    else catchUp(who)
  }
  docs.forEach((_, who) => catchUp(who))
  const [text, other] = texts.map(String)
  if (text !== other) throw new Error("the two windows differ")
  const updates = log.map(({ update }) => hex(update))
  return [...updates, `=${hex(text)}`, `+${hex(Y.encodeStateAsUpdate(docs[0]))}`].join(
    " ",
  )
}

for (let left = Number(process.argv[2]); left > 0; left -= 1) console.log(run())
