// Runs a struct-layout binary built from tools/struct-layout.c against the
// installed db.h and fails when its output differs from tools/struct-layout.json,
// the layout the binding's koffi structs are tested against.
//
//   node tools/check-layout.js ./struct-layout

"use strict";

const { execFileSync } = require("child_process");
const fs = require("fs");
const path = require("path");

const binary = process.argv[2];
if (!binary) {
  console.error("usage: node tools/check-layout.js <struct-layout binary>");
  process.exit(2);
}

const actual = JSON.parse(execFileSync(path.resolve(binary), { encoding: "utf8" }));
const expected = JSON.parse(
  fs.readFileSync(path.join(__dirname, "struct-layout.json"), "utf8"),
);

const a = JSON.stringify(actual, null, 2);
const e = JSON.stringify(expected, null, 2);
if (a !== e) {
  console.error("struct layout of the installed db.h differs from tools/struct-layout.json");
  console.error(a);
  process.exit(1);
}
console.log("struct layouts match db.h");
