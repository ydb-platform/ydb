'use strict';

const { source, key } = require('./assemble').modules('reader.js');
module.exports = "'use strict';\n" + source + 'module.exports = ' + key + ';\n';
