import { newQueryHandle } from '@grax/client';

const output = document.querySelector('#handle');
if (output) output.textContent = newQueryHandle();
// Tells the size stage that the first load is over.
document.documentElement.dataset.ready = '';
