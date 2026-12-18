#!/usr/bin/env node
// 把 overlay/ 下的自研实现文件覆盖到上游源码中。
// 约定: overlay 内文件按上游仓库相对路径存放, 文件名与上游占位文件一致,
//       也可以放入上游没有的新文件。流程: 先 overlay, 再 apply-patches, 再编译。
// 用法: node apply-overlay.js <上游源码目录> [overlay 目录]
const fs = require('fs');
const path = require('path');

const srcRoot = process.argv[2];
const overlayRoot = process.argv[3] || path.join(__dirname, '..', 'overlay');
if (!srcRoot) {
  console.error('usage: apply-overlay.js <semaphore src dir> [overlay dir]');
  process.exit(1);
}
if (!fs.existsSync(overlayRoot)) {
  console.log('overlay 目录不存在, 跳过');
  process.exit(0);
}

let count = 0;

function walk(dir, rel) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const from = path.join(dir, entry.name);
    const relPath = path.join(rel, entry.name);
    const to = path.join(srcRoot, relPath);
    if (entry.isDirectory()) {
      walk(from, relPath);
      continue;
    }
    fs.mkdirSync(path.dirname(to), { recursive: true });
    fs.copyFileSync(from, to);
    // 保持可执行位 (脚本类文件)
    const mode = fs.statSync(from).mode;
    fs.chmodSync(to, mode & 0o777);
    count += 1;
  }
}

walk(overlayRoot, '');
console.log(`overlay: 覆盖 ${count} 个文件`);
