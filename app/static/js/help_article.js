// Abrir inicia o GIF. Recolher descarrega a imagem e interrompe a animação.
document.querySelectorAll('.kb-demo').forEach(details => {
    details.addEventListener('toggle', () => {
        const image = details.querySelector('img');
        if (details.open) image.src = image.dataset.demoSrc;
        else image.removeAttribute('src');
    });
});
