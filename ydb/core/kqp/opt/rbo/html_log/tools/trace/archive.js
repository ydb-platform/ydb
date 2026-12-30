'use strict';

const fs = require('node:fs');

// Compressed payloads are base64url and metadata is script-escaped. Only a
// native template may start with this literal at a line boundary. Scan bytes,
// not UTF-8 text: a crash can truncate a multi-byte character in the suffix.
const template = Buffer.from('\n<template class="rbo-query"');
const maxEntryBytes = 256 * 1024 * 1024;
const decoder = new TextDecoder('utf-8', { fatal: true });

function load(fd, start, length, bytes = Buffer.allocUnsafe(length)) {
    for (let done = 0; done < length;) {
        const n = fs.readSync(fd, bytes, done, length - done, start + done);
        if (!n) throw Error('Capture was truncated during inspection. Retry with a fresh snapshot.');
        done += n;
    }
    return bytes.subarray(0, length);
}

function scan(fd, size, checkpoint, trailer) {
    const step = 1024 * 1024;
    const tags = checkpoint ? [template, checkpoint, trailer] : [template];
    const buffer = Buffer.allocUnsafe(step + Math.max(...tags.map(tag => tag.length)) - 1);
    const entries = [];
    let entry;
    function finish(end) {
        if (!entry) return;
        if (!checkpoint) entry.end = end;
        else if (entry.checkpoints < 2) {
            // Crash before the first tile. A subsequent writer may already
            // have sealed the empty template and appended a new query.
            const empty = template.length + 1 + checkpoint.length + trailer.length;
            if (!entry.closed || entry.end - entry.start === empty) return;
        }
        if (entry.end <= entry.start) throw Error('Invalid capture boundary');
        entries.push(entry);
    }
    for (let position = 0; position < size; position += step) {
        // Overlap handles a split at every possible byte of any tag.
        // Consume only matches starting in the non-overlapping part.
        const chunk = load(fd, position, Math.min(buffer.length, size - position), buffer);
        const offsets = [];
        for (const tag of tags) {
            for (let i = chunk.indexOf(tag); i >= 0 && i < step; i = chunk.indexOf(tag, i + tag.length)) {
                offsets.push({ at: position + i, tag });
            }
        }
        for (const { at, tag } of offsets.sort((a, b) => a.at - b.at)) {
            if (tag === template) {
                if (entry && checkpoint && !entry.closed) throw Error('Missing archive trailer before another query');
                finish(at + 1);
                entry = { start: at + 1, checkpoints: 0 };
            } else if (entry) {
                if (entry.closed) throw Error('Unexpected marker after archive trailer');
                if (tag === checkpoint) entry.checkpoints++;
                else entry.closed = true;
                entry.end = at + tag.length;
            }
        }
    }
    finish(size);
    return entries;
}

function readViews(fd, size, count) {
    const length = Math.min(size, 4 * 1024 * 1024 + 256);
    const tail = load(fd, size - length, length).toString('utf8');
    const tag = '<script id="optimizer-trace-initial-views" type="application/json">';
    const start = tail.lastIndexOf(tag);
    if (start < 0) return [];
    const text = tail.slice(start + tag.length).split('</script>', 1)[0];
    if (text.length > 1024 * 1024) return [];
    try {
        const entries = JSON.parse(text)?.entries;
        return Array.isArray(entries) && entries.length === count ? entries : [];
    } catch { return []; }
}

// Index once and keep only offsets. Reopen for selected documents so a
// long-lived user of the reader doesn't leak a descriptor per source file.
function capture(file) {
    if (!fs.statSync(file).isFile()) throw Error('Expected a regular file: ' + file);
    const fd = fs.openSync(file, 'r');
    let stat, parts, markers, views;
    try {
        stat = fs.fstatSync(fd);
        const first = load(fd, 0, Math.min(256, stat.size)).toString('latin1');
        const signature = /^<!doctype html>\n<!-- ([a-z0-9-]+)-archive-(v[34567]) -->\n/.exec(first);
        if (signature) {
            // Retain only the validated protocol markers. Rebuild the viewer
            // from our own assets, including when recovering a native file.
            markers = {
                header: signature[0],
                checkpoint: Buffer.from('<!-- ' + signature[1] + '-records-' + signature[2] + ' -->\n'),
                trailer: Buffer.from('</template>\n<!-- ' + signature[1] + '-archive-end-' + signature[2] + ' -->\n')
            };
        } else if (!first.startsWith('<!doctype html>\n<!-- optimizer-trace-report -->\n')) {
            return null;
        }
        parts = scan(fd, stat.size, markers?.checkpoint, markers?.trailer);
        if (!parts.length) throw Error('No recorded queries yet');
        views = markers ? [] : readViews(fd, stat.size, parts.length);
    } finally { fs.closeSync(fd); }

    function read(index) {
        const { start, end, closed } = parts[index];
        if (end - start > maxEntryBytes) throw Error('Single entry exceeds 256 MiB');
        const fd = fs.openSync(file, 'r');
        let bytes;
        try {
            const current = fs.fstatSync(fd);
            if (current.ino !== stat.ino || current.dev !== stat.dev) throw Error('Capture replaced during inspection');
            bytes = load(fd, start, end - start);
        } finally { fs.closeSync(fd); }
        return decoder.decode(bytes) + (markers && !closed ? '</template>\n' : '');
    }
    return { count: parts.length, read, markers, views };
}

module.exports = { capture };
