const fromExports = require('./dist/src');
const { DatabendDriver } = require('./dist/src/DatabendDriver');

const toExport = DatabendDriver;

// eslint-disable-next-line no-restricted-syntax
for (const [key, module] of Object.entries(fromExports)) {
  toExport[key] = module;
}

module.exports = toExport;
